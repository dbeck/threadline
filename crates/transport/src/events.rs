use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use anyhow::{Result, ensure};
use hyper::body::Bytes;
use hyper::header::{CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_TYPE, HeaderMap, HeaderValue};
use hyper::{Method, StatusCode};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use uuid::Uuid;

pub use crate::headers::{RequestHeaders, ResponseHeaders};

/// The provider protocol assigned to a listener. Forwarding does not read it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Protocol {
    Auto,
    OpenAi,
    Anthropic,
    Raw,
}

impl Protocol {
    pub fn name(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::OpenAi => "openai",
            Self::Anthropic => "anthropic",
            Self::Raw => "raw",
        }
    }

    /// The protocol of an exchange with this path, which has no query string.
    /// Token counting is raw under every protocol, because it repeats a
    /// conversation without continuing it.
    pub fn select(self, path: &str) -> Self {
        if path.ends_with("/messages/count_tokens") {
            return Self::Raw;
        }
        match self {
            Self::Auto if path.ends_with("/chat/completions") => Self::OpenAi,
            Self::Auto if path.ends_with("/v1/messages") => Self::Anthropic,
            Self::Auto => Self::Raw,
            selected => selected,
        }
    }
}

pub struct TransportEvent {
    pub exchange_id: Uuid,
    pub sequence: u64,
    pub observed_at: SystemTime,
    pub kind: EventKind,
}

pub enum EventKind {
    RequestStarted {
        protocol: Protocol,
        connection_id: Uuid,
        headers: RequestHeaders,
        method: Method,
        path: Option<String>,
        content_headers: ContentHeaders,
    },
    RequestChunk {
        offset: u64,
        bytes: Bytes,
    },
    RequestComplete {
        bytes: u64,
    },
    ResponseStarted {
        headers: ResponseHeaders,
        status: StatusCode,
        content_headers: ContentHeaders,
    },
    ResponseChunk {
        offset: u64,
        bytes: Bytes,
    },
    Completed {
        status: StatusCode,
        body: BodySummary,
    },
    Failed {
        cause: Failure,
        provider_status: Option<StatusCode>,
        proxy_status: Option<StatusCode>,
        body: BodySummary,
    },
}

pub struct ContentHeaders {
    pub content_type: Option<HeaderValue>,
    pub content_encoding: Vec<HeaderValue>,
    pub content_length: Option<u64>,
}

impl ContentHeaders {
    pub(crate) fn from_headers(headers: &HeaderMap) -> Self {
        let mut fields = Self {
            content_type: headers.get(CONTENT_TYPE).cloned(),
            content_encoding: headers.get_all(CONTENT_ENCODING).iter().cloned().collect(),
            content_length: headers
                .get(CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.parse().ok()),
        };
        if headers.contains_key(hyper::header::TRANSFER_ENCODING) {
            fields.content_length = None;
        }
        for name in crate::forward::connection_tokens(headers) {
            match name {
                CONTENT_TYPE => fields.content_type = None,
                CONTENT_ENCODING => fields.content_encoding.clear(),
                CONTENT_LENGTH => fields.content_length = None,
                _ => {}
            }
        }
        fields
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BodySummary {
    pub request_bytes: u64,
    pub response_bytes: u64,
    pub request_complete: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Failure {
    InvalidRequestTarget,
    UnsupportedRequest,
    RequestBody,
    UpstreamConnect,
    ConnectTimeout,
    UpstreamHeadersUnavailable,
    UnsupportedResponse,
    UpstreamBody,
    DownstreamCancelled,
    ShutdownDeadline,
}

#[derive(Clone, Default)]
pub struct TransportEvents {
    active: Arc<Mutex<Option<Arc<EventQueue>>>>,
}

impl TransportEvents {
    /// Attaches one reader for new exchanges. Queue capacity bounds ordinary entries.
    /// Terminal capacity bounds active exchanges plus unread terminal records.
    /// Dropping the reader releases blocked forwarders.
    pub fn subscribe(
        &self,
        queue_capacity: usize,
        terminal_capacity: usize,
    ) -> Result<EventReceiver> {
        let size = queue_capacity.saturating_add(terminal_capacity);
        ensure!(
            queue_capacity > 0 && terminal_capacity > 0 && size <= Semaphore::MAX_PERMITS,
            "invalid event queue capacities"
        );
        let mut active = self.active.lock().unwrap();
        ensure!(
            active.as_ref().is_none_or(|s| s.ordinary.is_closed()),
            "an event reader is already attached"
        );
        let (sender, receiver) = mpsc::channel(size);
        let ordinary = Arc::new(Semaphore::new(queue_capacity));
        let terminals = Arc::new(Semaphore::new(terminal_capacity));
        *active = Some(Arc::new(EventQueue {
            sender,
            ordinary: ordinary.clone(),
            terminals: terminals.clone(),
        }));
        Ok(EventReceiver {
            receiver,
            ordinary,
            terminals,
            next: None,
        })
    }

    pub(crate) fn current(&self) -> Option<Arc<EventQueue>> {
        self.active
            .lock()
            .unwrap()
            .as_ref()
            .filter(|s| !s.ordinary.is_closed())
            .cloned()
    }
}

pub struct EventReceiver {
    receiver: mpsc::Receiver<Entry>,
    ordinary: Arc<Semaphore>,
    terminals: Arc<Semaphore>,
    next: Option<TransportEvent>,
}

impl EventReceiver {
    /// Drains queued events after the last `TransportEvents` handle and its exchanges are dropped.
    pub async fn recv(&mut self) -> Option<TransportEvent> {
        if let Some(event) = self.next.take() {
            return Some(event);
        }
        let entry = self.receiver.recv().await?;
        Some(self.unpack(entry))
    }

    pub fn blocking_recv(&mut self) -> Option<TransportEvent> {
        if let Some(event) = self.next.take() {
            return Some(event);
        }
        let entry = self.receiver.blocking_recv()?;
        Some(self.unpack(entry))
    }

    fn unpack(&mut self, entry: Entry) -> TransportEvent {
        self.next = entry.second;
        entry.first
    }
}

impl Drop for EventReceiver {
    fn drop(&mut self) {
        self.ordinary.close();
        self.terminals.close();
    }
}

pub(crate) struct EventQueue {
    sender: mpsc::Sender<Entry>,
    pub ordinary: Arc<Semaphore>,
    pub terminals: Arc<Semaphore>,
}

struct Entry {
    first: TransportEvent,
    second: Option<TransportEvent>,
    _credit: OwnedSemaphorePermit,
}

impl EventQueue {
    pub fn publish(
        &self,
        first: TransportEvent,
        second: Option<TransportEvent>,
        credit: OwnedSemaphorePermit,
    ) {
        // Every queued entry owns one credit. Terminal credits remain usable when the data queue fills.
        let entry = Entry {
            first,
            second,
            _credit: credit,
        };
        if let Err(mpsc::error::TrySendError::Full(_)) = self.sender.try_send(entry) {
            unreachable!("queue capacity covers all issued credits");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Protocol::{self, *};

    #[test]
    fn only_auto_selects_by_the_end_of_the_path() {
        for (path, selected) in [
            ("/v1/chat/completions", OpenAi),
            ("/chat/completions", OpenAi),
            ("/api/v1/chat/completions", OpenAi),
            ("/v1/messages", Anthropic),
            ("/api/v1/messages", Anthropic),
            ("/messages", Raw),
            ("/v1/messages/batches", Raw),
            ("/v1/chat/completions/one", Raw),
            ("/v1/completions", Raw),
            ("/v1/responses", Raw),
            ("/v1/models", Raw),
            ("/", Raw),
            ("", Raw),
        ] {
            assert_eq!(Auto.select(path), selected, "{path}");
            for protocol in [OpenAi, Anthropic, Raw] {
                assert_eq!(protocol.select(path), protocol, "{path}");
            }
        }
    }

    #[test]
    fn token_counting_is_raw_under_every_protocol() {
        for protocol in [Auto, OpenAi, Anthropic, Raw] {
            for path in ["/v1/messages/count_tokens", "/messages/count_tokens"] {
                assert_eq!(protocol.select(path), Protocol::Raw, "{path}");
            }
        }
    }
}
