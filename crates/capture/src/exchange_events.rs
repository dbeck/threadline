use std::collections::HashMap;
use std::io::Write;
use std::sync::Arc;
use std::time::SystemTime;

use serde_json::Value;
use threadline_store::ContentWriter;
use threadline_store::conversation::{Call, ResponseOutcome, Usage};
use threadline_transport::events::ContentHeaders;

use crate::completion::CompletionFields;
use crate::decode::ContentEncoding;
use crate::events::{
    Event, ExchangeEvent, ExchangeMeta, ResponseBlock, ResponseIdentity, ToolCall,
};
use crate::exchange::{DecodedBody, Upload};
use crate::fields::sanitize_request;

/// Builds the events of one exchange. It decodes what scripts see apart from
/// what is recorded, and does nothing without subscribers.
pub(super) struct ExchangeEvents {
    enabled: bool,
    meta: ExchangeMeta,
    now: SystemTime,
    queue: Vec<ExchangeEvent>,
    upload: Upload,
    /// A request without a body counts as sent when the provider responds.
    sent_with_response: bool,
    collected: Option<WholeBody>,
    pub text: ResponseText,
}

impl ExchangeEvents {
    pub fn new(
        enabled: bool,
        meta: ExchangeMeta,
        headers: &ContentHeaders,
        now: SystemTime,
    ) -> Self {
        let upload = if enabled {
            Upload::start(&meta.method, headers)
                .unwrap_or(Upload::Failed("unsupported request encoding"))
        } else {
            Upload::Skipped
        };
        Self {
            enabled,
            meta,
            now,
            queue: Vec::new(),
            upload,
            sent_with_response: false,
            collected: None,
            text: ResponseText {
                enabled,
                ..Default::default()
            },
        }
    }

    pub fn set_time(&mut self, now: SystemTime) {
        self.now = now;
    }

    pub fn take(&mut self) -> Vec<ExchangeEvent> {
        std::mem::take(&mut self.queue)
    }

    pub fn push(&mut self, event: Event) {
        if self.enabled {
            self.queue.push(ExchangeEvent {
                meta: self.meta.clone(),
                emitted_at: self.now,
                event,
            });
        }
    }

    pub fn request_chunk(&mut self, bytes: &[u8]) {
        if self.upload.write(bytes).is_err() {
            self.upload = Upload::Failed("invalid request encoding");
        }
    }

    pub fn request_complete(&mut self, body_bytes: i64, complete: bool) {
        let upload = std::mem::replace(&mut self.upload, Upload::Skipped);
        if !self.enabled {
            return;
        }
        let body = if complete {
            upload
                .finish()
                .and_then(|body| readable_request(body.unwrap_or_default()))
        } else {
            Err("incomplete upload")
        };
        let body_issue = body.as_ref().err().copied();
        self.push(Event::RequestComplete {
            body: body.unwrap_or_default(),
            body_issue,
            body_bytes,
            complete,
        });
        if complete && body_bytes > 0 {
            self.push(Event::RequestSent);
        }
        self.sent_with_response = complete && body_bytes == 0;
    }

    pub fn response_started(&mut self) {
        if std::mem::take(&mut self.sent_with_response) {
            self.push(Event::RequestSent);
        }
    }

    /// Collects a body that scripts get as a whole.
    pub fn collect_body(&mut self, status: u16, headers: &ContentHeaders) {
        if self.enabled {
            self.collected = Some(WholeBody::new(&self.meta.method, status, headers));
        }
    }

    pub fn response_chunk(&mut self, bytes: &[u8]) {
        if let Some(body) = &mut self.collected {
            body.write(bytes);
        }
    }

    pub fn take_whole_body(&mut self) -> Option<Vec<u8>> {
        self.collected.take().map(WholeBody::finish)
    }

    /// The frame, the text it added and the blocks it finished.
    pub fn frame(&mut self, raw: &[u8], fields: &CompletionFields) {
        if !self.enabled {
            return;
        }
        let raw: Arc<[u8]> = raw.into();
        self.push(Event::ResponseFrame { raw: raw.clone() });
        if self.text.pieces.is_empty() {
            self.chunk(Piece::raw(String::new()), raw, fields.into());
        } else {
            self.pieces(raw, fields.into());
        }
        self.blocks();
    }

    /// What a stream still held when it ended.
    pub fn end_stream(&mut self, rest: &[u8], fields: &CompletionFields) {
        self.pieces(Arc::new([]), fields.into());
        if !rest.trim_ascii().is_empty() {
            self.frame(rest, fields);
        }
    }

    pub fn send_whole_body(&mut self, body: &[u8], identity: ResponseIdentity) {
        if !self.enabled {
            return;
        }
        let raw: Arc<[u8]> = body.into();
        self.push(Event::ResponseFrame { raw: raw.clone() });
        let text = String::from_utf8_lossy(body).into_owned();
        self.chunk(Piece::raw(text), raw, identity);
    }

    pub fn blocks(&mut self) {
        for block in std::mem::take(&mut self.text.blocks) {
            self.push(Event::ResponseBlock(block));
        }
    }

    pub fn tool_calls(&mut self, fields: &CompletionFields) {
        let mut calls = std::mem::take(&mut self.text.calls);
        calls.sort_by_key(|call| call.index);
        for call in calls {
            let identity = fields.into();
            self.push(Event::ToolCall { call, identity });
        }
    }

    pub fn response_complete(
        &mut self,
        fields: &CompletionFields,
        usage: Option<Usage>,
        outcome: ResponseOutcome,
        res_bytes: i64,
    ) {
        let text = &mut self.text;
        let event = Event::ResponseComplete {
            content: text.streams.remove("Prose").unwrap_or_default(),
            thinking: std::mem::take(&mut text.thinking),
            finish_reason: fields.finish_reason.clone().unwrap_or_default(),
            identity: fields.into(),
            usage: Usage {
                extra_hash: None,
                ..usage.unwrap_or_default()
            },
            outcome,
            res_bytes,
        };
        self.push(event);
    }

    fn pieces(&mut self, raw: Arc<[u8]>, identity: ResponseIdentity) {
        for piece in std::mem::take(&mut self.text.pieces) {
            self.chunk(piece, raw.clone(), identity.clone());
        }
    }

    fn chunk(&mut self, piece: Piece, raw: Arc<[u8]>, identity: ResponseIdentity) {
        self.push(Event::ResponseChunk {
            stream: piece.stream,
            piece: piece.text,
            assembled: piece.assembled,
            raw,
            identity,
        });
    }
}

impl From<&CompletionFields> for ResponseIdentity {
    fn from(fields: &CompletionFields) -> Self {
        Self {
            response_id: fields.id.clone(),
            response_created: fields.created,
            served_model: fields.model.clone(),
        }
    }
}

/// Credentials can be found only in JSON, so scripts get no other body.
fn readable_request(body: Vec<u8>) -> Result<String, &'static str> {
    const INVALID: &str = "invalid JSON";
    let body = String::from_utf8(body).map_err(|_| INVALID)?;
    if body.is_empty() {
        return Ok(body);
    }
    match serde_json::from_str(&body).map_err(|_| INVALID)? {
        Value::Object(mut fields) if fields.contains_key("mcp_servers") => {
            sanitize_request(&mut fields);
            Ok(Value::Object(fields).to_string())
        }
        _ => Ok(body),
    }
}

/// The text of a response as the provider sent it. The parsers add it before
/// they normalize what is stored.
#[derive(Default)]
pub(super) struct ResponseText {
    enabled: bool,
    streams: HashMap<&'static str, String>,
    /// Thinking and inline thinking in the order they arrived.
    thinking: String,
    pieces: Vec<Piece>,
    blocks: Vec<ResponseBlock>,
    calls: Vec<ToolCall>,
}

struct Piece {
    stream: &'static str,
    text: String,
    assembled: String,
}

impl Piece {
    fn raw(text: String) -> Self {
        Self {
            stream: "Raw",
            assembled: text.clone(),
            text,
        }
    }
}

impl ResponseText {
    pub fn enabled(&self) -> bool {
        self.enabled
    }

    pub fn append(&mut self, stream: &'static str, piece: &str) {
        if !self.enabled || piece.is_empty() {
            return;
        }
        let assembled = self.streams.entry(stream).or_default();
        assembled.push_str(piece);
        self.pieces.push(Piece {
            stream,
            text: piece.to_owned(),
            assembled: assembled.clone(),
        });
        if stream != "Prose" {
            self.thinking.push_str(piece);
        }
    }

    /// `assembled` holds the arguments of this call so far.
    pub fn append_arguments(&mut self, piece: &str, assembled: &str) {
        if self.enabled && !piece.is_empty() {
            self.pieces.push(Piece {
                stream: "ToolCall",
                text: piece.to_owned(),
                assembled: assembled.to_owned(),
            });
        }
    }

    pub fn call(&mut self, call: &Call, arguments: String) {
        if self.enabled {
            self.calls.push(ToolCall {
                index: call.index,
                id: call.provider_id.clone(),
                name: call.name.clone(),
                arguments,
            });
        }
    }

    pub fn block(&mut self, block: ResponseBlock) {
        if self.enabled {
            self.blocks.push(block);
        }
    }

    pub fn clear_pieces(&mut self) {
        self.pieces.clear();
    }
}

struct WholeBody {
    decoder: Option<Box<dyn ContentWriter>>,
    decoded: DecodedBody,
}

impl WholeBody {
    fn new(method: &str, status: u16, headers: &ContentHeaders) -> Self {
        let decoded = DecodedBody::default();
        // An unknown encoding is passed on as it arrives.
        let decoder = ContentEncoding::from_headers(headers)
            .and_then(|coding| coding.decoder(method, Some(status), Box::new(decoded.clone())))
            .unwrap_or_else(|_| Box::new(decoded.clone()));
        Self {
            decoder: Some(decoder),
            decoded,
        }
    }

    fn write(&mut self, bytes: &[u8]) {
        if let Some(decoder) = &mut self.decoder
            && decoder.write_all(bytes).is_err()
        {
            self.decoder = None;
        }
    }

    /// Returns what could be decoded.
    fn finish(self) -> Vec<u8> {
        if let Some(decoder) = self.decoder {
            let _ = decoder.finish();
        }
        self.decoded.0.take()
    }
}
