mod call;
mod completion;
mod request;
mod response;
mod sse;
mod text;

use std::cell::RefCell;
use std::collections::HashMap;
use std::io::{self, Write};
use std::rc::Rc;

use anyhow::Result;
use serde_json::{Map, Value};
use threadline_store::conversation::{ModelEvent, ParsedCapture, ParsedEvent};
use threadline_store::{CaptureIssue, ContentWriter, ConversationStore, IssueKind};
use threadline_transport::events::{ContentHeaders, EventKind, TransportEvent};
use uuid::Uuid;

use crate::decode::ContentEncoding;
use crate::{cause_name, event_record, identity, micros};
use response::Response;

/// Feed events in receiver order, including the terminal event for every exchange.
/// After a store error, discard the capture and reopen the writer.
pub struct OpenAiCapture<'a> {
    store: &'a mut ConversationStore,
    exchanges: HashMap<Uuid, Exchange>,
    retain_raw: bool,
}

impl<'a> OpenAiCapture<'a> {
    pub fn new(store: &'a mut ConversationStore) -> Self {
        Self {
            store,
            exchanges: HashMap::new(),
            retain_raw: false,
        }
    }

    /// Raw chunks retain the original bytes, including any credentials.
    pub fn with_raw(mut self) -> Self {
        self.retain_raw = true;
        self
    }

    pub fn apply(&mut self, event: &TransportEvent) -> Result<(Option<i64>, Vec<ModelEvent>)> {
        let id = event.exchange_id;
        let ts_us = micros(event.observed_at)?;
        let raw = self.retain_raw.then(|| event_record(event)).transpose()?;
        let mut capture = ParsedCapture::new(id, event.sequence);
        if let EventKind::RequestStarted {
            connection_id,
            headers,
            method,
            path,
            content_headers,
        } = &event.kind
        {
            let path = path.as_deref().map(|p| p.split('?').next().unwrap_or(p));
            if path.is_some_and(|p| p.ends_with("/messages/count_tokens")) {
                return self.store.apply(capture, raw);
            }
            capture.inputs.push(ParsedEvent::ExchangeStarted {
                ts_us,
                connection_id: Some(connection_id.to_string()),
                method: method.to_string(),
                path: path.map(str::to_owned),
                protocol: "openai".into(),
                identity: identity(headers),
                user_agent: headers.user_agent.clone(),
                sdk_fingerprint: headers.sdk_fingerprint.clone(),
                retry_count: headers.retry_count,
                anthropic_version: None,
                anthropic_beta: vec![],
            });
            let upload = Upload::start(method.as_str(), content_headers).unwrap_or_else(|_| {
                unparsed(
                    &mut capture,
                    ts_us,
                    "request",
                    "unsupported request encoding",
                );
                Upload::Unparsed
            });
            self.exchanges.insert(
                id,
                Exchange {
                    started_us: ts_us,
                    method: method.to_string(),
                    upload: Some(upload),
                    response: None,
                },
            );
        } else if let Some(exchange) = self.exchanges.get_mut(&id) {
            exchange.observe(event, ts_us, &mut capture)?;
            if matches!(
                event.kind,
                EventKind::Completed { .. } | EventKind::Failed { .. }
            ) {
                self.exchanges.remove(&id);
            }
        }
        self.store.apply(capture, raw)
    }
}

struct Exchange {
    started_us: i64,
    method: String,
    upload: Option<Upload>,
    response: Option<Response>,
}

impl Exchange {
    fn observe(
        &mut self,
        event: &TransportEvent,
        ts_us: i64,
        capture: &mut ParsedCapture,
    ) -> Result<()> {
        match &event.kind {
            EventKind::RequestStarted { .. } => unreachable!(),
            EventKind::RequestChunk { bytes, .. } => {
                if let Some(upload) = &mut self.upload
                    && upload.write(bytes).is_err()
                {
                    *upload = Upload::Unparsed;
                    unparsed(capture, ts_us, "request", "invalid request encoding");
                }
            }
            EventKind::RequestComplete { bytes } => {
                let Some(upload) = self.upload.take() else {
                    anyhow::bail!("duplicate request completion");
                };
                let mut request = None;
                let mut identity = None;
                let mut issue = None;
                if let Upload::Decoding { body, decoder } = upload {
                    if decoder.finish().is_err() {
                        issue = Some("incomplete request encoding");
                    } else if let Some((chat, key)) = request::split(body.0.take(), capture) {
                        request = Some(Box::new(chat));
                        identity = key;
                    } else {
                        // A malformed late message invalidates all earlier content references.
                        *capture = ParsedCapture::new(event.exchange_id, event.sequence);
                        issue = Some("invalid chat request");
                    }
                }
                capture.inputs.push(ParsedEvent::RequestComplete {
                    ts_us,
                    complete: true,
                    body_bytes: (*bytes).try_into()?,
                    identity,
                    request,
                });
                if let Some(detail) = issue {
                    unparsed(capture, ts_us, "request", detail);
                }
            }
            EventKind::ResponseStarted {
                status,
                headers,
                content_headers,
            } => {
                self.response = Some(Response::start(
                    &self.method,
                    status.as_u16(),
                    headers,
                    content_headers,
                    capture,
                    ts_us,
                ));
            }
            EventKind::ResponseChunk { bytes, .. } => {
                if let Some(response) = &mut self.response {
                    response.push(bytes, capture, ts_us);
                }
            }
            EventKind::Completed { body, .. } | EventKind::Failed { body, .. } => {
                let req_bytes = body.request_bytes.try_into()?;
                let res_bytes = body.response_bytes.try_into()?;
                let duration_ms = ts_us.saturating_sub(self.started_us).max(0) / 1000;
                if self.upload.take().is_some() {
                    capture.inputs.push(ParsedEvent::RequestComplete {
                        ts_us,
                        complete: false,
                        body_bytes: req_bytes,
                        identity: None,
                        request: None,
                    });
                }
                let failed = matches!(event.kind, EventKind::Failed { .. });
                let sections = self
                    .response
                    .take()
                    .map(|r| r.finish(capture, ts_us, failed))
                    .unwrap_or_default();
                let terminal = if let EventKind::Failed {
                    cause,
                    provider_status,
                    proxy_status,
                    ..
                } = &event.kind
                {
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
                capture.inputs.push(terminal);
            }
        }
        if self.upload.is_none()
            && let Some(response) = self.response.take_if(|r| r.ready())
        {
            response.finish(capture, ts_us, false);
        }
        Ok(())
    }
}

type Fields = Map<String, Value>;

fn store_fields(capture: &mut ParsedCapture, kind: &str, fields: Fields) -> Option<String> {
    (!fields.is_empty()).then(|| capture.add_content(kind, Value::Object(fields).to_string()))
}

// Keep changing extension values in provider order without retaining whole frames.
fn store_extras(capture: &mut ParsedCapture, mut frames: Vec<Fields>) -> Option<String> {
    frames.retain(|fields| !fields.is_empty());
    frames.dedup();
    match frames.len() {
        0 => None,
        1 => store_fields(capture, "extra", frames.pop().unwrap()),
        _ => {
            let values = frames.into_iter().map(Value::Object).collect();
            Some(capture.add_content("extra", Value::Array(values).to_string()))
        }
    }
}

fn unparsed(capture: &mut ParsedCapture, ts_us: i64, stage: &'static str, detail: &'static str) {
    capture.issue(CaptureIssue {
        ts_us,
        stage,
        kind: IssueKind::Unparsed,
        detail,
        candidates: vec![],
    });
}

enum Upload {
    Decoding {
        body: DecodedBody,
        decoder: Box<dyn ContentWriter>,
    },
    Unparsed,
}

impl Upload {
    fn start(method: &str, headers: &ContentHeaders) -> Result<Self> {
        let body = DecodedBody::default();
        let decoder = ContentEncoding::from_headers(headers)?.decoder(
            method,
            None,
            Box::new(body.clone()),
        )?;
        Ok(Self::Decoding { body, decoder })
    }

    fn write(&mut self, bytes: &[u8]) -> io::Result<()> {
        match self {
            Self::Decoding { decoder, .. } => decoder.write_all(bytes),
            Self::Unparsed => Ok(()),
        }
    }
}

// The decoder owns its destination until finish consumes it.
#[derive(Clone, Default)]
struct DecodedBody(Rc<RefCell<Vec<u8>>>);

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
