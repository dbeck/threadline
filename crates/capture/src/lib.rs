mod anthropic;
mod completion;
pub mod decode;
pub mod events;
mod exchange;
mod exchange_events;
mod fields;
mod message;
mod model_events;
mod openai;
mod response;
pub mod signature;
mod sse;
mod text;

pub use exchange::ExchangeCapture;
pub use model_events::ModelEventBus;
pub use text::InlineThinking;

use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Result;
use events::EventBus;
use serde_json::{Value, json};
use threadline_store::conversation::HarnessIdentity;
use threadline_store::{ConversationStore, EventBlob, EventRecord, raw};
use threadline_transport::events::{
    BodySummary, ContentHeaders, EventKind, EventReceiver, Failure, RequestHeaders, TransportEvent,
};

pub fn record(
    receiver: &mut EventReceiver,
    mut store: ConversationStore,
    retain_raw: bool,
    inline_thinking: InlineThinking,
    events: EventBus,
    mut model_events: ModelEventBus,
) -> Result<()> {
    let mut capture = ExchangeCapture::new(&mut store)
        .with_inline_thinking(inline_thinking)
        .with_events(events);
    if retain_raw {
        capture = capture.with_raw();
    }
    while let Some(event) = receiver.blocking_recv() {
        let (_, committed) = capture.apply(&event)?;
        for event in committed {
            model_events.publish(event);
        }
    }
    store.close()
}

fn micros(time: SystemTime) -> Result<i64> {
    let value = match time.duration_since(UNIX_EPOCH) {
        Ok(delta) => i128::try_from(delta.as_micros())?,
        Err(error) => -i128::try_from(error.duration().as_micros())?,
    };
    Ok(value.try_into()?)
}

fn header(bytes: &[u8]) -> Value {
    match std::str::from_utf8(bytes) {
        Ok(text) => json!(text),
        Err(_) => json!(bytes),
    }
}

fn raw_content_headers(fields: &ContentHeaders) -> Value {
    let encodings: Vec<_> = fields
        .content_encoding
        .iter()
        .map(|v| header(v.as_bytes()))
        .collect();
    json!({
        "content_type": fields.content_type.as_ref().map(|v| header(v.as_bytes())),
        "content_encoding": encodings,
        "content_length": fields.content_length
    })
}

fn body_summary(body: &BodySummary) -> Value {
    json!({
        "request_bytes": body.request_bytes,
        "response_bytes": body.response_bytes,
        "request_complete": body.request_complete
    })
}

fn cause_name(cause: Failure) -> &'static str {
    match cause {
        Failure::InvalidRequestTarget => "invalid_request_target",
        Failure::UnsupportedRequest => "unsupported_request",
        Failure::RequestBody => "request_body",
        Failure::UpstreamConnect => "upstream_connect",
        Failure::ConnectTimeout => "connect_timeout",
        Failure::UpstreamHeadersUnavailable => "upstream_headers_unavailable",
        Failure::UnsupportedResponse => "unsupported_response",
        Failure::UpstreamBody => "upstream_body",
        Failure::DownstreamCancelled => "downstream_cancelled",
        Failure::ShutdownDeadline => "shutdown_deadline",
    }
}

fn identity(headers: &RequestHeaders) -> Option<HarnessIdentity> {
    HarnessIdentity::from_headers(
        headers
            .session_headers
            .iter()
            .map(|(name, value)| (*name, value.as_str())),
    )
}

fn without_query(path: &str) -> &str {
    path.split_once('?').map_or(path, |(path, _)| path)
}

fn event_record(event: &TransportEvent) -> Result<EventRecord<'_>> {
    use EventKind::*;
    let (type_name, payload, chunk) = match &event.kind {
        RequestStarted {
            connection_id,
            headers,
            method,
            path,
            content_headers,
            ..
        } => (
            raw::REQUEST_STARTED,
            json!({
                "method": method.as_str(),
                "path": path.as_deref().map(without_query),
                "content_headers": raw_content_headers(content_headers),
                "connection_id": connection_id.to_string(),
                "identity": identity(headers),
                "user_agent": headers.user_agent,
                "sdk_fingerprint": headers.sdk_fingerprint,
                "retry_count": headers.retry_count,
                "anthropic_version": headers.anthropic_version,
                "anthropic_beta": headers.anthropic_beta,
            }),
            None,
        ),
        RequestChunk { offset, bytes } => (
            raw::REQUEST_CHUNK,
            json!({"offset": offset, "bytes": bytes.len()}),
            Some(bytes),
        ),
        RequestComplete { bytes } => (raw::REQUEST_COMPLETE, json!({"bytes": bytes}), None),
        ResponseStarted {
            headers,
            status,
            content_headers,
        } => (
            raw::RESPONSE_STARTED,
            json!({
                "status": status.as_u16(),
                "content_headers": raw_content_headers(content_headers),
                "provider_request_id": headers.provider_request_id,
                "lb_request_id": headers.lb_request_id,
                "provider_receive_time": headers.provider_receive_time,
            }),
            None,
        ),
        ResponseChunk { offset, bytes } => (
            raw::RESPONSE_CHUNK,
            json!({"offset": offset, "bytes": bytes.len()}),
            Some(bytes),
        ),
        Completed { status, body } => (
            raw::COMPLETED,
            json!({"status": status.as_u16(), "body": body_summary(body)}),
            None,
        ),
        Failed {
            cause,
            provider_status,
            proxy_status,
            body,
        } => (
            raw::FAILED,
            json!({
                "cause": cause_name(*cause),
                "provider_status": provider_status.map(|s| s.as_u16()),
                "proxy_status": proxy_status.map(|s| s.as_u16()),
                "body": body_summary(body)
            }),
            None,
        ),
    };
    let Value::Object(payload) = payload else {
        unreachable!("event payloads are objects")
    };
    Ok(EventRecord {
        exchange_id: event.exchange_id,
        sequence: event.sequence,
        ts_us: micros(event.observed_at)?,
        type_name,
        payload,
        blob: chunk.map(|bytes| EventBlob {
            role: "chunk",
            kind: "chunk",
            bytes,
        }),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn preserves_header_octets_and_signed_observation_times() -> Result<()> {
        assert_eq!(header(b"text/plain"), json!("text/plain"));
        assert_eq!(header(&[255, 65]), json!([255, 65]));
        for (n, m) in [(999, 0), (1001, 1)] {
            assert_eq!(micros(UNIX_EPOCH + Duration::from_nanos(n))?, m);
            assert_eq!(micros(UNIX_EPOCH - Duration::from_nanos(n))?, -m);
        }
        Ok(())
    }
}
