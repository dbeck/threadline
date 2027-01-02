use std::cell::RefCell;
use std::collections::HashMap;
use std::io::{self, Write};
use std::rc::Rc;

use anyhow::Result;
use serde_json::Value;
use threadline_store::conversation::{
    HarnessIdentity, ModelEvent, ParsedCapture, ParsedEvent, Request, ResponseOutcome,
};
use threadline_store::{CaptureIssue, ContentWriter, ConversationStore, IssueKind};
use threadline_transport::events::{ContentHeaders, EventKind, Protocol, TransportEvent};
use uuid::Uuid;

use crate::completion::CompletionFields;
use crate::decode::ContentEncoding;
use crate::events::{Event, EventBus, ExchangeMeta, RequestHeaders, ResponseIdentity};
use crate::exchange_events::ExchangeEvents;
use crate::response::{Response, ResponseHead};
use crate::text::InlineThinking;
use crate::{anthropic, cause_name, event_record, identity, micros, openai};

/// Feed events in receiver order, including the terminal event for every exchange.
/// After a store error, discard the capture and reopen the writer.
pub struct ExchangeCapture<'a> {
    store: &'a mut ConversationStore,
    exchanges: HashMap<Uuid, Exchange>,
    retain_raw: bool,
    inline_thinking: InlineThinking,
    events: EventBus,
}

impl<'a> ExchangeCapture<'a> {
    pub fn new(store: &'a mut ConversationStore) -> Self {
        Self {
            store,
            exchanges: HashMap::new(),
            retain_raw: false,
            inline_thinking: InlineThinking::default(),
            events: EventBus::default(),
        }
    }

    /// Raw chunks retain the original bytes, including any credentials.
    pub fn with_raw(mut self) -> Self {
        self.retain_raw = true;
        self
    }

    pub fn with_inline_thinking(mut self, mode: InlineThinking) -> Self {
        self.inline_thinking = mode;
        self
    }

    /// Sends the events of each exchange to the subscribers of `events`.
    pub fn with_events(mut self, events: EventBus) -> Self {
        self.events = events;
        self
    }

    pub fn apply(&mut self, event: &TransportEvent) -> Result<(Option<i64>, Vec<ModelEvent>)> {
        let id = event.exchange_id;
        let ts_us = micros(event.observed_at)?;
        let raw = self.retain_raw.then(|| event_record(event)).transpose()?;
        let mut capture = ParsedCapture::new(id, event.sequence);
        let mut script_events = Vec::new();
        if let EventKind::RequestStarted {
            protocol,
            connection_id,
            headers,
            method,
            path,
            content_headers,
        } = &event.kind
        {
            let path = path.as_deref().map(crate::without_query);
            let identity = identity(headers);
            let protocol = protocol.select(path.unwrap_or_default());
            let kind = RequestKind::classify(protocol, method.as_str(), path, content_headers);
            let mut events = ExchangeEvents::new(
                self.events.has_subscribers(),
                ExchangeMeta {
                    exchange_id: id.to_string(),
                    connection_id: connection_id.to_string(),
                    method: method.to_string(),
                    path: path.unwrap_or_default().to_owned(),
                    protocol: protocol.name(),
                },
                content_headers,
                event.observed_at,
            );
            events.push(Event::ExchangeStarted {
                headers: RequestHeaders {
                    user_agent: headers.user_agent.clone(),
                    sdk_fingerprint: headers.sdk_fingerprint.clone(),
                    retry_count: headers.retry_count,
                    anthropic_version: headers.anthropic_version.clone(),
                    anthropic_beta: headers.anthropic_beta.clone(),
                },
                session_id: identity.as_ref().map(|id| id.harness_id.clone()),
            });
            script_events = events.take();
            capture.inputs.push(ParsedEvent::ExchangeStarted {
                ts_us,
                connection_id: Some(connection_id.to_string()),
                method: method.to_string(),
                path: path.map(str::to_owned),
                protocol: protocol.name().into(),
                identity: identity.clone(),
                user_agent: headers.user_agent.clone(),
                sdk_fingerprint: headers.sdk_fingerprint.clone(),
                retry_count: headers.retry_count,
                anthropic_version: headers.anthropic_version.clone(),
                anthropic_beta: headers.anthropic_beta.clone(),
            });
            let upload = if matches!(kind, RequestKind::Metadata) {
                Upload::Skipped
            } else {
                Upload::start(method.as_str(), content_headers).unwrap_or_else(|_| {
                    kind.upload_error(&mut capture, ts_us, "unsupported request encoding")
                })
            };
            self.exchanges.insert(
                id,
                Exchange {
                    started_us: ts_us,
                    protocol,
                    inline_thinking: self.inline_thinking,
                    method: method.to_string(),
                    identity,
                    kind,
                    upload: Some(upload),
                    response: None,
                    events,
                },
            );
        } else if let Some(exchange) = self.exchanges.get_mut(&id) {
            exchange.observe(event, ts_us, &mut capture)?;
            script_events = exchange.events.take();
            if matches!(
                event.kind,
                EventKind::Completed { .. } | EventKind::Failed { .. }
            ) {
                self.exchanges.remove(&id);
            }
        }
        let committed = self.store.apply(capture, raw)?;
        for event in script_events {
            self.events.publish(event);
        }
        Ok(committed)
    }
}

enum RequestKind {
    Metadata,
    Chat,
    Pending(Option<EarlyResponse>),
}

struct EarlyResponse {
    head: ResponseHead,
    chunks: Vec<(i64, Vec<u8>)>,
}

impl RequestKind {
    fn classify(
        protocol: Protocol,
        method: &str,
        path: Option<&str>,
        headers: &ContentHeaders,
    ) -> Self {
        let path = path.unwrap_or_default();
        let endpoint = match protocol {
            Protocol::OpenAi => "/chat/completions",
            Protocol::Anthropic => "/messages",
            Protocol::Raw | Protocol::Auto => return Self::Metadata,
        };
        if method != "POST" {
            return Self::Metadata;
        }
        if path.ends_with(endpoint) {
            return Self::Chat;
        }
        if let Some(value) = &headers.content_type {
            let media = value
                .to_str()
                .unwrap_or_default()
                .split(';')
                .next()
                .unwrap_or_default()
                .trim()
                .to_ascii_lowercase();
            if media != "application/json" && !media.ends_with("+json") {
                return Self::Metadata;
            }
        }
        Self::Pending(None)
    }

    fn upload_error(
        &self,
        capture: &mut ParsedCapture,
        ts_us: i64,
        detail: &'static str,
    ) -> Upload {
        if matches!(self, Self::Pending(_)) {
            Upload::Failed(detail)
        } else {
            unparsed(capture, ts_us, "request", detail);
            Upload::Skipped
        }
    }
}

struct Exchange {
    started_us: i64,
    protocol: Protocol,
    inline_thinking: InlineThinking,
    method: String,
    identity: Option<HarnessIdentity>,
    kind: RequestKind,
    upload: Option<Upload>,
    response: Option<Response>,
    events: ExchangeEvents,
}

impl Exchange {
    fn split_request(
        &self,
        body: Vec<u8>,
        capture: &mut ParsedCapture,
    ) -> Option<(Request, Option<HarnessIdentity>)> {
        if self.protocol == Protocol::Anthropic {
            anthropic::request::split(body, capture).map(|request| (request, None))
        } else {
            openai::request::split(body, self.inline_thinking, capture)
        }
    }

    fn complete_upload(
        &mut self,
        event: &TransportEvent,
        ts_us: i64,
        body_bytes: i64,
        capture: &mut ParsedCapture,
    ) -> Result<()> {
        let Some(upload) = self.upload.take() else {
            anyhow::bail!("duplicate request completion");
        };
        let mut request = None;
        let mut identity = self.identity.take();
        let mut issue = None;
        match upload.finish() {
            Ok(Some(body)) => {
                if matches!(self.kind, RequestKind::Pending(_))
                    && serde_json::from_slice::<Value>(&body)
                        .is_ok_and(|v| v.get("messages").is_none())
                {
                    self.kind = RequestKind::Metadata;
                } else if let Some((chat, key)) = self.split_request(body, capture) {
                    request = Some(Box::new(chat));
                    identity = identity.or(key);
                } else {
                    // A malformed late message invalidates all earlier content references.
                    *capture = ParsedCapture::new(event.exchange_id, event.sequence);
                    issue = Some("invalid chat request");
                }
            }
            Ok(None) => {}
            Err(detail) => issue = Some(detail),
        }
        capture.inputs.push(ParsedEvent::RequestComplete {
            ts_us,
            complete: true,
            body_bytes,
            identity,
            request,
        });
        if let Some(detail) = issue {
            unparsed(capture, ts_us, "request", detail);
        }
        if let RequestKind::Pending(early) = &mut self.kind {
            if let Some(early) = early.take() {
                let mut response = Response::start(
                    self.protocol,
                    &self.method,
                    self.inline_thinking,
                    early.head,
                    capture,
                );
                for (observed, bytes) in early.chunks {
                    response.push(&bytes, capture, observed, &mut self.events);
                }
                if response.has_frames() {
                    self.events.take_whole_body();
                }
                self.response = Some(response);
            }
            self.kind = RequestKind::Chat;
        }
        Ok(())
    }

    fn observe(
        &mut self,
        event: &TransportEvent,
        ts_us: i64,
        capture: &mut ParsedCapture,
    ) -> Result<()> {
        self.events.set_time(event.observed_at);
        match &event.kind {
            EventKind::RequestStarted { .. } => unreachable!(),
            EventKind::RequestChunk { bytes, .. } => {
                self.events.request_chunk(bytes);
                if let Some(upload) = &mut self.upload
                    && upload.write(bytes).is_err()
                {
                    *upload = self
                        .kind
                        .upload_error(capture, ts_us, "invalid request encoding");
                }
            }
            EventKind::RequestComplete { bytes } => {
                let bytes = (*bytes).try_into()?;
                self.events.request_complete(bytes, true);
                self.complete_upload(event, ts_us, bytes, capture)?;
            }
            EventKind::ResponseStarted {
                status,
                headers,
                content_headers,
            } => {
                let status = status.as_u16();
                let head = ResponseHead::record(
                    status,
                    headers,
                    content_headers,
                    capture,
                    ts_us,
                    &mut self.events,
                );
                self.events.collect_body(status, content_headers);
                match &mut self.kind {
                    RequestKind::Chat => {
                        let response = Response::start(
                            self.protocol,
                            &self.method,
                            self.inline_thinking,
                            head,
                            capture,
                        );
                        if response.has_frames() {
                            self.events.take_whole_body();
                        }
                        self.response = Some(response);
                    }
                    RequestKind::Pending(early) => {
                        *early = Some(EarlyResponse {
                            head,
                            chunks: Vec::new(),
                        })
                    }
                    RequestKind::Metadata => {}
                }
            }
            EventKind::ResponseChunk { bytes, .. } => {
                self.events.response_chunk(bytes);
                if let Some(response) = &mut self.response {
                    response.push(bytes, capture, ts_us, &mut self.events);
                } else if let RequestKind::Pending(Some(early)) = &mut self.kind {
                    early.chunks.push((ts_us, bytes.to_vec()));
                }
            }
            EventKind::Completed { body, .. } | EventKind::Failed { body, .. } => {
                let req_bytes = body.request_bytes.try_into()?;
                let res_bytes = body.response_bytes.try_into()?;
                let duration_ms = ts_us.saturating_sub(self.started_us).max(0) / 1000;
                if self.upload.take().is_some() {
                    self.events.request_complete(req_bytes, false);
                    capture.inputs.push(ParsedEvent::RequestComplete {
                        ts_us,
                        complete: false,
                        body_bytes: req_bytes,
                        identity: self.identity.take(),
                        request: None,
                    });
                }
                let failed = matches!(event.kind, EventKind::Failed { .. });
                let sections = self
                    .response
                    .take()
                    .map(|r| r.finish(capture, ts_us, failed, &mut self.events))
                    .unwrap_or_default();
                if let Some(body) = self.events.take_whole_body()
                    && !failed
                {
                    self.events
                        .send_whole_body(&body, ResponseIdentity::default());
                    self.events.response_complete(
                        &CompletionFields::default(),
                        None,
                        ResponseOutcome::Complete,
                        res_bytes,
                    );
                }
                let terminal = if let EventKind::Failed {
                    cause,
                    provider_status,
                    proxy_status,
                    ..
                } = &event.kind
                {
                    if proxy_status.is_some() {
                        let error = cause_name(*cause);
                        self.events.push(Event::UpstreamFailed { error });
                    }
                    ParsedEvent::UpstreamFailed {
                        ts_us,
                        req_bytes: Some(req_bytes),
                        res_bytes: Some(res_bytes),
                        duration_ms: Some(duration_ms),
                        sections,
                        cause: cause_name(*cause).into(),
                        provider_status: provider_status.map(|s| s.as_u16()),
                        proxy_status: proxy_status.map(|s| s.as_u16()),
                    }
                } else {
                    ParsedEvent::ExchangeFinished {
                        ts_us,
                        req_bytes,
                        res_bytes,
                        duration_ms,
                        sections,
                    }
                };
                self.events.push(Event::ExchangeFinished {
                    req_bytes,
                    res_bytes,
                    duration_ms,
                });
                capture.inputs.push(terminal);
            }
        }
        if self.upload.is_none()
            && let Some(response) = self.response.take_if(|r| r.ready())
        {
            response.finish(capture, ts_us, false, &mut self.events);
        }
        Ok(())
    }
}

pub(super) fn unparsed(
    capture: &mut ParsedCapture,
    ts_us: i64,
    stage: &'static str,
    detail: &'static str,
) {
    capture.issue(CaptureIssue {
        ts_us,
        stage,
        kind: IssueKind::Unparsed,
        detail,
        candidates: vec![],
    });
}

pub(super) enum Upload {
    Decoding {
        body: DecodedBody,
        decoder: Box<dyn ContentWriter>,
    },
    Skipped,
    Failed(&'static str),
}

impl Upload {
    pub fn start(method: &str, headers: &ContentHeaders) -> Result<Self> {
        let body = DecodedBody::default();
        let decoder = ContentEncoding::from_headers(headers)?.decoder(
            method,
            None,
            Box::new(body.clone()),
        )?;
        Ok(Self::Decoding { body, decoder })
    }

    pub fn write(&mut self, bytes: &[u8]) -> io::Result<()> {
        match self {
            Self::Decoding { decoder, .. } => decoder.write_all(bytes),
            Self::Skipped | Self::Failed(_) => Ok(()),
        }
    }

    pub fn finish(self) -> Result<Option<Vec<u8>>, &'static str> {
        match self {
            Self::Decoding { body, decoder } => {
                decoder
                    .finish()
                    .map_err(|_| "incomplete request encoding")?;
                Ok(Some(body.0.take()))
            }
            Self::Skipped => Ok(None),
            Self::Failed(detail) => Err(detail),
        }
    }
}

// The decoder owns its destination until finish consumes it.
#[derive(Clone, Default)]
pub(super) struct DecodedBody(pub Rc<RefCell<Vec<u8>>>);

impl Write for DecodedBody {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.borrow_mut().write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl ContentWriter for DecodedBody {
    fn finish(self: Box<Self>) -> io::Result<()> {
        Ok(())
    }
}
