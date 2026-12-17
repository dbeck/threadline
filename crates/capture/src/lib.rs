use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Result;
use serde_json::{Value, json};
use threadline_store::{CaptureStore, EventBlob, EventRecord};
use threadline_transport::events::{
    BodySummary, ContentHeaders, EventKind, EventReceiver, Failure, TransportEvent,
};

pub fn record(receiver: &mut EventReceiver, store: &mut CaptureStore) -> Result<()> {
    while let Some(event) = receiver.blocking_recv() {
        store.append(event_record(&event)?)?;
    }
    Ok(())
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

fn headers(fields: &ContentHeaders) -> Value {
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

fn event_record(event: &TransportEvent) -> Result<EventRecord<'_>> {
    use EventKind::*;
    let (type_name, payload, chunk) = match &event.kind {
        RequestStarted {
            method,
            path,
            content_headers,
        } => (
            "raw_request_started",
            json!({"method": method.as_str(), "path": path, "content_headers": headers(content_headers)}),
            None,
        ),
        RequestChunk { offset, bytes } => (
            "raw_request_chunk",
            json!({"offset": offset, "bytes": bytes.len()}),
            Some(bytes),
        ),
        RequestComplete { bytes } => ("raw_request_complete", json!({"bytes": bytes}), None),
        ResponseStarted {
            status,
            content_headers,
        } => (
            "raw_response_started",
            json!({"status": status.as_u16(), "content_headers": headers(content_headers)}),
            None,
        ),
        ResponseChunk { offset, bytes } => (
            "raw_response_chunk",
            json!({"offset": offset, "bytes": bytes.len()}),
            Some(bytes),
        ),
        Completed { status, body } => (
            "raw_completed",
            json!({"status": status.as_u16(), "body": body_summary(body)}),
            None,
        ),
        Failed {
            cause,
            provider_status,
            proxy_status,
            body,
        } => (
            "raw_failed",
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
