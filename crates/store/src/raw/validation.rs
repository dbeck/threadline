use anyhow::{Context, Result, bail, ensure};
use serde_json::Value;

use super::{
    COMPLETED, FAILED, REQUEST_CHUNK, REQUEST_COMPLETE, REQUEST_STARTED, RESPONSE_CHUNK,
    RESPONSE_STARTED, RawEvent, RawExchangeSummary, RawOutcome,
};
use crate::blobs;

impl RawExchangeSummary {
    pub(super) fn start(event: &RawEvent) -> Result<Self> {
        ensure!(
            event.type_name == REQUEST_STARTED,
            "expected a request start"
        );
        ensure!(event.blobs.is_empty(), "unexpected request start blobs");
        let payload = &event.payload;
        validate_headers(&payload["content_headers"])?;
        let method = text(&payload["method"], "method")?;
        let path = match payload.get("path").context("missing request path")? {
            Value::Null => None,
            value => {
                let path = text(value, "path")?;
                ensure!(!path.contains('?'), "query in request path");
                Some(path)
            }
        };
        Ok(Self {
            exchange_id: event.exchange_id.clone(),
            started_ts_us: event.ts_us,
            method,
            path,
            outcome: RawOutcome::Interrupted,
            provider_status: None,
            request_bytes: 0,
            response_bytes: 0,
            request_complete: false,
        })
    }

    pub(super) fn observe(&mut self, event: &RawEvent) -> Result<()> {
        ensure!(
            self.outcome == RawOutcome::Interrupted,
            "event after terminal"
        );
        let payload = &event.payload;
        let kind = event.type_name.as_str();
        if !matches!(kind, REQUEST_CHUNK | RESPONSE_CHUNK) {
            ensure!(event.blobs.is_empty(), "unexpected blob references");
        }
        match kind {
            REQUEST_CHUNK => {
                ensure!(!self.request_complete, "chunk after request completion");
                add_chunk(event, &mut self.request_bytes)?;
            }
            REQUEST_COMPLETE => {
                ensure!(!self.request_complete, "duplicate request completion");
                ensure!(
                    payload["bytes"].as_u64() == Some(self.request_bytes),
                    "request total mismatch"
                );
                self.request_complete = true;
            }
            RESPONSE_STARTED => {
                ensure!(self.provider_status.is_none(), "duplicate response start");
                validate_headers(&payload["content_headers"])?;
                self.provider_status = Some(status(&payload["status"])?);
            }
            RESPONSE_CHUNK => {
                ensure!(
                    self.provider_status.is_some(),
                    "chunk before response start"
                );
                add_chunk(event, &mut self.response_bytes)?;
            }
            COMPLETED | FAILED => self.finish(kind, payload)?,
            REQUEST_STARTED => bail!("duplicate request start"),
            _ => bail!("unknown raw event type"),
        }
        Ok(())
    }

    fn finish(&mut self, kind: &str, payload: &Value) -> Result<()> {
        let body = &payload["body"];
        ensure!(
            body["request_bytes"].as_u64() == Some(self.request_bytes)
                && body["response_bytes"].as_u64() == Some(self.response_bytes)
                && body["request_complete"].as_bool() == Some(self.request_complete),
            "terminal body summary mismatch"
        );
        self.outcome = if kind == COMPLETED {
            ensure!(
                Some(status(&payload["status"])?) == self.provider_status,
                "completed response status mismatch"
            );
            RawOutcome::Completed
        } else {
            let provider = optional_status(payload, "provider_status")?;
            let proxy_status = optional_status(payload, "proxy_status")?;
            ensure!(
                provider == self.provider_status,
                "failed response status mismatch"
            );
            ensure!(
                provider.is_none() || proxy_status.is_none(),
                "proxy status after response start"
            );
            RawOutcome::Failed {
                cause: text(&payload["cause"], "failure cause")?,
                proxy_status,
            }
        };
        Ok(())
    }
}

fn add_chunk(event: &RawEvent, total: &mut u64) -> Result<()> {
    ensure!(event.blobs.len() == 1, "expected one chunk reference");
    let hash = event
        .blobs
        .get("chunk")
        .context("missing chunk reference")?;
    blobs::validate_hash(hash)?;
    ensure!(
        event.payload["offset"].as_u64() == Some(*total),
        "chunk offset mismatch"
    );
    let length = event.payload["bytes"]
        .as_u64()
        .context("invalid chunk length")?;
    ensure!(length > 0, "empty chunk");
    *total = total.checked_add(length).context("body length overflow")?;
    Ok(())
}

fn text(value: &Value, field: &str) -> Result<String> {
    let value = value
        .as_str()
        .filter(|s| !s.is_empty() && !s.contains(char::is_control))
        .with_context(|| format!("invalid {field}"))?;
    Ok(value.to_owned())
}

fn status(value: &Value) -> Result<u16> {
    let code = value
        .as_u64()
        .filter(|code| (100..=999).contains(code))
        .context("invalid HTTP status")?;
    Ok(code as u16)
}

fn optional_status(payload: &Value, field: &str) -> Result<Option<u16>> {
    match payload
        .get(field)
        .with_context(|| format!("missing {field}"))?
    {
        Value::Null => Ok(None),
        code => Ok(Some(status(code)?)),
    }
}

fn validate_headers(headers: &Value) -> Result<()> {
    fn header(value: &Value) -> bool {
        match value {
            Value::String(_) => true,
            Value::Array(bytes) => bytes.iter().all(|b| b.as_u64().is_some_and(|n| n <= 255)),
            _ => false,
        }
    }

    let content_type = headers
        .get("content_type")
        .context("missing content type")?;
    ensure!(
        content_type.is_null() || header(content_type),
        "invalid content type"
    );
    let encodings = headers["content_encoding"]
        .as_array()
        .context("missing content encodings")?;
    ensure!(encodings.iter().all(header), "invalid content encoding");
    let length = headers
        .get("content_length")
        .context("missing content length")?;
    ensure!(
        length.is_null() || length.is_u64(),
        "invalid content length"
    );
    Ok(())
}
