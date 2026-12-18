mod request;
mod text;

use std::cell::RefCell;
use std::collections::HashMap;
use std::io::{self, Write};
use std::rc::Rc;

use anyhow::Result;
use threadline_store::conversation::{ModelEvent, ParsedCapture, ParsedEvent};
use threadline_store::{CaptureIssue, ContentWriter, ConversationStore, IssueKind};
use threadline_transport::events::{ContentHeaders, EventKind, TransportEvent};
use uuid::Uuid;

use crate::decode::ContentEncoding;
use crate::{event_record, identity, micros};

/// Feed events in receiver order. Only request events produce parsed evidence.
/// After a store error, discard the capture and reopen the writer.
pub struct OpenAiCapture<'a> {
    store: &'a mut ConversationStore,
    uploads: HashMap<Uuid, Upload>,
    retain_raw: bool,
}

impl<'a> OpenAiCapture<'a> {
    pub fn new(store: &'a mut ConversationStore) -> Self {
        Self {
            store,
            uploads: HashMap::new(),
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
        match &event.kind {
            EventKind::RequestStarted {
                connection_id,
                headers,
                method,
                path,
                content_headers,
            } => {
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
                    unparsed(&mut capture, ts_us, "unsupported request encoding");
                    Upload::Unparsed
                });
                self.uploads.insert(id, upload);
            }
            EventKind::RequestChunk { bytes, .. } => {
                if let Some(upload) = self.uploads.get_mut(&id)
                    && upload.write(bytes).is_err()
                {
                    *upload = Upload::Unparsed;
                    unparsed(&mut capture, ts_us, "invalid request encoding");
                }
            }
            EventKind::RequestComplete { bytes } => {
                let Some(upload) = self.uploads.remove(&id) else {
                    return self.store.apply(capture, raw);
                };
                let mut request = None;
                let mut identity = None;
                let mut issue = None;
                if let Upload::Decoding { body, decoder } = upload {
                    if decoder.finish().is_err() {
                        issue = Some("incomplete request encoding");
                    } else if let Some((chat, key)) = request::split(body.0.take(), &mut capture) {
                        request = Some(Box::new(chat));
                        identity = key;
                    } else {
                        // A malformed late message invalidates all earlier content references.
                        capture = ParsedCapture::new(id, event.sequence);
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
                    unparsed(&mut capture, ts_us, detail);
                }
            }
            EventKind::Completed { .. } | EventKind::Failed { .. } => {
                self.uploads.remove(&id);
            }
            EventKind::ResponseStarted { .. } | EventKind::ResponseChunk { .. } => {}
        }
        self.store.apply(capture, raw)
    }
}

fn unparsed(capture: &mut ParsedCapture, ts_us: i64, detail: &'static str) {
    capture.issue(CaptureIssue {
        ts_us,
        stage: "request",
        kind: IssueKind::Unparsed,
        detail,
        candidates: vec![],
    });
}

enum Upload {
    Decoding {
        body: RequestBody,
        decoder: Box<dyn ContentWriter>,
    },
    Unparsed,
}

impl Upload {
    fn start(method: &str, headers: &ContentHeaders) -> Result<Self> {
        let body = RequestBody::default();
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
struct RequestBody(Rc<RefCell<Vec<u8>>>);

impl Write for RequestBody {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.borrow_mut().write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl ContentWriter for RequestBody {
    fn finish(self: Box<Self>) -> io::Result<()> {
        Ok(())
    }
}
