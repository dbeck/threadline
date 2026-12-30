use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use hyper::body::{Body, Bytes};
use hyper::{HeaderMap, Request, StatusCode};
use tokio::sync::OwnedSemaphorePermit;
use uuid::Uuid;

use crate::events::{
    BodySummary, ContentHeaders, EventKind, EventQueue, Failure, Protocol, RequestHeaders,
    ResponseHeaders, TransportEvent, TransportEvents,
};

pub(crate) struct ConnectionEvents {
    id: Uuid,
    protocol: Protocol,
    transport_events: TransportEvents,
    active: Mutex<Vec<Exchange>>,
}

impl ConnectionEvents {
    pub fn new(protocol: Protocol, transport_events: TransportEvents) -> Self {
        Self {
            id: Uuid::now_v7(),
            protocol,
            transport_events,
            active: Mutex::default(),
        }
    }

    pub async fn start<B: Body>(&self, request: &Request<B>) -> Option<Exchange> {
        let (queue, terminal, credit) = loop {
            let queue = self.transport_events.current()?;
            let Ok(terminal) = queue.terminals.clone().acquire_owned().await else {
                continue;
            };
            let Ok(credit) = queue.ordinary.clone().acquire_owned().await else {
                continue;
            };
            if !queue.ordinary.is_closed() {
                break (queue, terminal, credit);
            }
        };
        let empty = request.body().is_end_stream();
        let mut state = State {
            id: Uuid::now_v7(),
            sequence: 0,
            queue: queue.clone(),
            terminal: Some(terminal),
            status: None,
            response_complete: false,
            upload: Upload::Open,
            request_body_error: false,
            summary: BodySummary {
                request_bytes: 0,
                response_bytes: 0,
                request_complete: false,
            },
        };
        let started = EventKind::RequestStarted {
            protocol: self.protocol,
            connection_id: self.id,
            headers: RequestHeaders::from_headers(request.headers()),
            method: request.method().clone(),
            path: request.uri().path_and_query().map(|p| p.path().to_owned()),
            content_headers: ContentHeaders::from_headers(request.headers()),
        };
        let complete = empty.then(|| state.complete_request());
        state.publish(started, complete, credit);
        let exchange = Exchange {
            state: Arc::new(Mutex::new(state)),
            queue,
        };
        let mut active = self.active.lock().unwrap();
        active.retain(|e| {
            e.state.lock().unwrap().terminal.is_some() && !e.queue.ordinary.is_closed()
        });
        active.push(exchange.clone());
        Some(exchange)
    }

    pub fn cancel(&self, cause: Failure) {
        for exchange in self.active.lock().unwrap().drain(..) {
            let mut state = exchange.state.lock().unwrap();
            if cause == Failure::DownstreamCancelled && state.response_complete {
                state.abandon_upload();
            }
            state.fail(cause, None);
        }
    }
}

impl Drop for ConnectionEvents {
    fn drop(&mut self) {
        self.cancel(Failure::DownstreamCancelled);
    }
}

#[derive(Clone)]
pub(crate) struct Exchange {
    pub state: Arc<Mutex<State>>,
    pub queue: Arc<EventQueue>,
}

impl Exchange {
    pub fn fail(&self, cause: Failure, proxy_status: Option<StatusCode>) {
        self.state.lock().unwrap().fail(cause, proxy_status);
    }

    pub async fn response(&self, status: StatusCode, headers: &HeaderMap, empty: bool) {
        let Ok(credit) = self.queue.ordinary.clone().acquire_owned().await else {
            return;
        };
        let mut state = self.state.lock().unwrap();
        if state.terminal.is_some() {
            state.status = Some(status);
            state.publish(
                EventKind::ResponseStarted {
                    status,
                    headers: ResponseHeaders::from_headers(headers),
                    content_headers: ContentHeaders::from_headers(headers),
                },
                None,
                credit,
            );
            state.response_complete = empty;
            state.finish_if_complete();
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Direction {
    Request,
    Response,
}

#[derive(PartialEq, Eq)]
enum Upload {
    Open,
    Complete,
    Abandoned,
}

pub(crate) struct State {
    id: Uuid,
    sequence: u64,
    queue: Arc<EventQueue>,
    terminal: Option<OwnedSemaphorePermit>,
    status: Option<StatusCode>,
    response_complete: bool,
    upload: Upload,
    request_body_error: bool,
    summary: BodySummary,
}

impl State {
    fn event(&mut self, kind: EventKind) -> TransportEvent {
        let sequence = self.sequence;
        self.sequence += 1;
        TransportEvent {
            exchange_id: self.id,
            sequence,
            observed_at: SystemTime::now(),
            kind,
        }
    }

    fn publish(
        &mut self,
        first: EventKind,
        second: Option<EventKind>,
        credit: OwnedSemaphorePermit,
    ) {
        let first = self.event(first);
        let second = second.map(|kind| self.event(kind));
        self.queue.publish(first, second, credit);
    }

    fn complete_request(&mut self) -> EventKind {
        self.upload = Upload::Complete;
        self.summary.request_complete = true;
        EventKind::RequestComplete {
            bytes: self.summary.request_bytes,
        }
    }

    pub fn observe(
        &mut self,
        direction: Direction,
        bytes: Option<&Bytes>,
        end: bool,
        credit: OwnedSemaphorePermit,
    ) {
        if self.terminal.is_none() {
            return;
        }
        let chunk = bytes.filter(|b| !b.is_empty()).map(|bytes| {
            let bytes = bytes.clone();
            match direction {
                Direction::Request => {
                    let offset = self.summary.request_bytes;
                    self.summary.request_bytes += bytes.len() as u64;
                    EventKind::RequestChunk { offset, bytes }
                }
                Direction::Response => {
                    let offset = self.summary.response_bytes;
                    self.summary.response_bytes += bytes.len() as u64;
                    EventKind::ResponseChunk { offset, bytes }
                }
            }
        });
        let mut complete = None;
        if end {
            match direction {
                Direction::Request if self.upload == Upload::Open => {
                    complete = Some(self.complete_request())
                }
                Direction::Response => self.response_complete = true,
                _ => {}
            }
        }
        if let Some(first) = chunk {
            self.publish(first, complete, credit);
        } else if let Some(first) = complete {
            self.publish(first, None, credit);
        }
        self.finish_if_complete();
    }

    pub fn abandon_upload(&mut self) {
        if self.upload == Upload::Open {
            self.upload = Upload::Abandoned;
            self.finish_if_complete();
        }
    }

    pub fn body_error(&mut self, direction: Direction) {
        match direction {
            Direction::Request => {
                self.request_body_error = true;
                if self.status.is_some() {
                    self.fail(Failure::RequestBody, None);
                }
            }
            Direction::Response => self.fail(Failure::UpstreamBody, None),
        }
    }

    fn finish_if_complete(&mut self) {
        if self.response_complete && self.upload != Upload::Open {
            if self.request_body_error {
                self.fail(Failure::RequestBody, None);
            } else {
                self.finish(EventKind::Completed {
                    status: self.status.expect("accepted response"),
                    body: self.summary,
                });
            }
        }
    }

    fn fail(&mut self, cause: Failure, proxy_status: Option<StatusCode>) {
        let cause = if self.request_body_error {
            Failure::RequestBody
        } else {
            cause
        };
        self.finish(EventKind::Failed {
            cause,
            provider_status: self.status,
            proxy_status,
            body: self.summary,
        });
    }

    fn finish(&mut self, kind: EventKind) {
        if let Some(credit) = self.terminal.take() {
            self.publish(kind, None, credit);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::Full;
    use std::future::Future;
    use std::task::{Context, Waker};

    #[tokio::test]
    async fn closing_the_reader_releases_admission_and_data_waiters() -> anyhow::Result<()> {
        for terminals in [1, 2] {
            let transport_events = TransportEvents::default();
            let reader = transport_events.subscribe(1, terminals)?;
            let connection = ConnectionEvents::new(Protocol::OpenAi, transport_events.clone());
            let request = Request::new(Full::new(Bytes::new()));
            let first = connection.start(&request).await.unwrap();
            let mut waiting = Box::pin(connection.start(&request));
            assert!(
                waiting
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            assert_eq!(first.queue.terminals.available_permits(), 0);
            drop(reader);
            if terminals == 1 {
                assert!(waiting.as_mut().await.is_none());
            }
            let mut replacement = transport_events.subscribe(1, 1)?;
            if terminals == 1 {
                connection.start(&request).await.unwrap();
            } else {
                waiting.await.unwrap();
            }
            assert!(matches!(
                replacement.recv().await.unwrap().kind,
                EventKind::RequestStarted { .. }
            ));
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_recorded_body_error_survives_cleanup_and_keeps_its_prefix() -> anyhow::Result<()> {
        let transport_events = TransportEvents::default();
        let mut reader = transport_events.subscribe(4, 1)?;
        let connection = ConnectionEvents::new(Protocol::OpenAi, transport_events);
        let req = Request::new(Full::new(Bytes::from_static(b"abc")));
        let exchange = connection.start(&req).await.unwrap();
        let credit = exchange.queue.ordinary.clone().acquire_owned().await?;
        {
            let mut state = exchange.state.lock().unwrap();
            state.observe(
                Direction::Request,
                Some(&Bytes::from_static(b"a")),
                false,
                credit,
            );
            state.body_error(Direction::Request);
        }
        exchange.fail(
            Failure::UpstreamHeadersUnavailable,
            Some(StatusCode::BAD_GATEWAY),
        );
        drop(connection);
        drop(exchange);
        let mut events = Vec::new();
        while let Some(e) = reader.recv().await {
            events.push(e.kind);
        }
        assert!(
            matches!(events.as_slice(),[EventKind::RequestStarted{..},EventKind::RequestChunk{..},
            EventKind::Failed {cause:Failure::RequestBody,proxy_status:Some(StatusCode::BAD_GATEWAY),body,..}]
            if !body.request_complete && body.request_bytes==1)
        );
        Ok(())
    }
}
