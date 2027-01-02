//! Events about requests and responses, sent to the scripts of this process.

use std::sync::Arc;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::time::SystemTime;

use serde::{Serialize, Serializer};
use threadline_store::conversation::{ResponseOutcome, Usage};

#[derive(Clone, Debug, Serialize)]
pub struct ExchangeEvent {
    #[serde(flatten)]
    pub meta: ExchangeMeta,
    #[serde(skip)]
    pub emitted_at: SystemTime,
    #[serde(flatten)]
    pub event: Event,
}

/// Fields that all events of one exchange share.
#[derive(Clone, Debug, Serialize)]
pub struct ExchangeMeta {
    pub exchange_id: String,
    pub connection_id: String,
    pub method: String,
    pub path: String,
    pub protocol: &'static str,
}

#[derive(Clone, Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Event {
    ExchangeStarted {
        headers: RequestHeaders,
        session_id: Option<String>,
    },
    /// The upload ended or broke off.
    RequestComplete {
        /// Empty if `body_issue` says why the body cannot be shown.
        body: String,
        body_issue: Option<&'static str>,
        body_bytes: i64,
        complete: bool,
    },
    RequestSent,
    UpstreamResponded {
        status: u16,
        headers: ResponseHeaders,
        streaming: bool,
    },
    /// One frame of an event stream, or a whole body.
    ResponseFrame {
        #[serde(serialize_with = "as_bytes")]
        raw: Arc<[u8]>,
    },
    /// Text that a frame adds to a stream. A frame without text gives one
    /// chunk of the stream `Raw`.
    ResponseChunk {
        stream: &'static str,
        piece: String,
        /// The stream so far, with this piece.
        assembled: String,
        #[serde(serialize_with = "as_bytes")]
        raw: Arc<[u8]>,
        #[serde(flatten)]
        identity: ResponseIdentity,
    },
    ResponseBlock(ResponseBlock),
    ToolCall {
        #[serde(flatten)]
        call: ToolCall,
        #[serde(flatten)]
        identity: ResponseIdentity,
    },
    ResponseComplete {
        content: String,
        thinking: String,
        finish_reason: String,
        #[serde(flatten)]
        identity: ResponseIdentity,
        #[serde(flatten)]
        usage: Usage,
        outcome: ResponseOutcome,
        res_bytes: i64,
    },
    /// The proxy answered in place of the provider.
    UpstreamFailed {
        error: &'static str,
    },
    ExchangeFinished {
        req_bytes: i64,
        res_bytes: i64,
        duration_ms: i64,
    },
}

#[derive(Clone, Debug, Serialize)]
pub struct RequestHeaders {
    pub user_agent: Option<String>,
    pub sdk_fingerprint: Option<String>,
    pub retry_count: Option<i64>,
    pub anthropic_version: Option<String>,
    pub anthropic_beta: Vec<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct ResponseHeaders {
    pub provider_request_id: Option<String>,
    pub lb_request_id: Option<String>,
    pub provider_receive_time: Option<String>,
    pub content_encoding: Option<String>,
}

/// What the provider has said about the response so far.
#[derive(Clone, Debug, Default, Serialize)]
pub struct ResponseIdentity {
    pub response_id: Option<String>,
    pub response_created: Option<i64>,
    pub served_model: Option<String>,
}

/// A finished content block of an Anthropic response.
#[derive(Clone, Debug, Serialize)]
pub struct ResponseBlock {
    pub ordinal: usize,
    pub index: Option<i64>,
    pub kind: String,
    pub provider_type: Option<String>,
    pub content: String,
    pub id: Option<String>,
    pub call_id: Option<String>,
    pub name: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct ToolCall {
    pub index: i64,
    pub id: String,
    pub name: String,
    pub arguments: String,
}

fn as_bytes<S: Serializer>(raw: &Arc<[u8]>, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_bytes(raw)
}

/// Sends events to subscribers in this process. Every subscriber has its own
/// unbounded queue.
#[derive(Default)]
pub struct EventBus {
    senders: Vec<Sender<ExchangeEvent>>,
}

impl EventBus {
    pub fn subscribe(&mut self) -> Receiver<ExchangeEvent> {
        let (sender, receiver) = channel();
        self.senders.push(sender);
        receiver
    }

    pub(crate) fn has_subscribers(&self) -> bool {
        !self.senders.is_empty()
    }

    pub(crate) fn publish(&mut self, event: ExchangeEvent) {
        self.senders
            .retain(|sender| sender.send(event.clone()).is_ok());
    }
}
