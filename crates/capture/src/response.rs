use std::io::Write;

use threadline_store::ContentWriter;
use threadline_store::conversation::{ParsedCapture, ParsedEvent, ResponseOutcome, Section};
use threadline_transport::events::{ContentHeaders, Protocol, ResponseHeaders};

use crate::completion::Completion;
use crate::decode::ContentEncoding;
use crate::events::{self, Event};
use crate::exchange::{DecodedBody, unparsed};
use crate::exchange_events::ExchangeEvents;
use crate::fields::store_extras;
use crate::sse::SseParser;
use crate::text::InlineThinking;
use crate::{anthropic, openai};

pub(super) struct Response {
    decoder: Option<Box<dyn ContentWriter>>,
    decoded: DecodedBody,
    stream: Option<SseParser>,
    completion: Box<dyn Completion>,
    rejected: bool,
    compressed: bool,
    bodyless: bool,
    bytes: i64,
    damaged: bool,
}

pub(super) struct ResponseHead {
    ts_us: i64,
    status: u16,
    streaming: bool,
    coding: Option<ContentEncoding>,
}

impl ResponseHead {
    pub fn record(
        status: u16,
        headers: &ResponseHeaders,
        content: &ContentHeaders,
        capture: &mut ParsedCapture,
        ts_us: i64,
        events: &mut ExchangeEvents,
    ) -> Self {
        let streaming = content
            .content_type
            .as_ref()
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| {
                v.split(';')
                    .next()
                    .unwrap_or_default()
                    .trim()
                    .eq_ignore_ascii_case("text/event-stream")
            });
        let coding = ContentEncoding::from_headers(content).ok();
        let content_encoding = coding.as_ref().and_then(ContentEncoding::normalized);
        events.response_started();
        events.push(Event::UpstreamResponded {
            status,
            headers: events::ResponseHeaders {
                provider_request_id: headers.provider_request_id.clone(),
                lb_request_id: headers.lb_request_id.clone(),
                provider_receive_time: headers.provider_receive_time.clone(),
                content_encoding: content_encoding.clone(),
            },
            streaming,
        });
        capture.inputs.push(ParsedEvent::UpstreamResponded {
            ts_us,
            status,
            streaming,
            content_encoding,
            provider_request_id: headers.provider_request_id.clone(),
            lb_request_id: headers.lb_request_id.clone(),
            provider_receive_time: headers.provider_receive_time.clone(),
        });
        Self {
            ts_us,
            status,
            streaming,
            coding,
        }
    }
}

impl Response {
    pub fn start(
        protocol: Protocol,
        method: &str,
        inline_thinking: InlineThinking,
        head: ResponseHead,
        capture: &mut ParsedCapture,
    ) -> Self {
        let ResponseHead {
            ts_us,
            status,
            streaming,
            coding,
        } = head;
        let decoded = DecodedBody::default();
        let bodyless = crate::decode::bodyless(method, status);
        let decoder = coding.as_ref().and_then(|encoding| {
            encoding
                .decoder(method, Some(status), Box::new(decoded.clone()))
                .ok()
        });
        let completion: Box<dyn Completion> = match protocol {
            Protocol::Anthropic => Box::<anthropic::completion::Completion>::default(),
            _ => Box::new(openai::completion::Completion::new(inline_thinking)),
        };
        let mut response = Self {
            decoder,
            decoded,
            bodyless,
            stream: streaming.then(SseParser::default),
            completion,
            rejected: status >= 400,
            compressed: coding.is_some_and(|c| !c.is_identity()),
            damaged: false,
            bytes: 0,
        };
        if response.decoder.is_none() && !bodyless {
            response.damage(capture, ts_us, "unsupported response encoding");
        }
        response
    }

    fn damage(&mut self, capture: &mut ParsedCapture, ts_us: i64, detail: &'static str) {
        if !self.damaged {
            unparsed(capture, ts_us, "response", detail);
            self.damaged = true;
            self.decoder = None;
        }
    }

    /// Whether the body arrives in frames. Scripts get any other body as a whole.
    pub fn has_frames(&self) -> bool {
        self.stream.is_some() && !self.rejected && !self.bodyless
    }

    pub fn push(
        &mut self,
        bytes: &[u8],
        capture: &mut ParsedCapture,
        ts_us: i64,
        events: &mut ExchangeEvents,
    ) {
        self.bytes += bytes.len() as i64;
        if self.provider_error() {
            return;
        }
        let Some(decoder) = &mut self.decoder else {
            return;
        };
        let invalid = decoder.write_all(bytes).is_err();
        self.feed_stream(capture, ts_us, false, events);
        if invalid {
            self.damage(capture, ts_us, "invalid response encoding");
        }
    }

    fn feed_stream(
        &mut self,
        capture: &mut ParsedCapture,
        ts_us: i64,
        end: bool,
        events: &mut ExchangeEvents,
    ) {
        let Some(stream) = &mut self.stream else {
            return;
        };
        let completion = &mut self.completion;
        let result = stream.feed(&self.decoded.0.take(), end, |raw, data| {
            let result = data.map_or(Ok(()), |data| {
                completion.parse(data, true, capture, ts_us, &mut events.text)
            });
            events.frame(raw, completion.fields());
            result
        });
        if let Err(detail) = result {
            self.damage(capture, ts_us, detail);
        }
    }

    fn provider_error(&self) -> bool {
        self.rejected || self.completion.provider_error()
    }

    fn ended(&self) -> bool {
        let done = self.stream.as_ref().is_some_and(|s| s.done);
        self.completion.ended(done)
    }

    // A compressed stream can deliver its last event before its checksum.
    pub fn ready(&self) -> bool {
        !self.compressed && !self.provider_error() && self.stream.is_some() && self.ended()
    }

    pub fn finish(
        mut self,
        capture: &mut ParsedCapture,
        ts_us: i64,
        failed: bool,
        events: &mut ExchangeEvents,
    ) -> Vec<Section> {
        if self.bodyless && self.bytes == 0 && !self.provider_error() {
            return Vec::new();
        }
        if failed {
            self.feed_stream(capture, ts_us, true, events);
        } else if !self.provider_error()
            && let Some(decoder) = self.decoder.take()
        {
            let invalid = decoder.finish().is_err();
            self.feed_stream(capture, ts_us, true, events);
            if invalid {
                self.damage(capture, ts_us, "incomplete response encoding");
            } else if let Some(stream) = &self.stream {
                let finished = self.completion.finished();
                let truncated = stream.truncated();
                if !self.ended() && truncated {
                    self.damage(capture, ts_us, "truncated event stream");
                } else if !self.ended() && !finished && !self.provider_error() {
                    self.damage(capture, ts_us, "missing stream completion");
                }
            } else {
                let body = self.decoded.0.take();
                let text = &mut events.text;
                if let Err(detail) = self.completion.parse(&body, false, capture, ts_us, text) {
                    self.damage(capture, ts_us, detail);
                }
            }
        }
        let interrupted = failed || self.damaged || self.provider_error();
        if let Err(detail) = self.completion.finish(capture, ts_us, &mut events.text)
            && !interrupted
        {
            self.damage(capture, ts_us, detail);
        }
        let sections = self.completion.sections(capture, &mut events.text);
        if let Some(stream) = &self.stream {
            let rest = if failed { &[] } else { stream.rest() };
            events.end_stream(rest, self.completion.fields());
        } else {
            events.text.clear_pieces();
        }
        events.blocks();
        events.tool_calls(self.completion.fields());
        if let Some(body) = events.take_whole_body()
            && !failed
        {
            events.send_whole_body(&body, (&*self.completion.fields()).into());
        }
        let missing = sections.as_ref().is_some_and(Vec::is_empty);
        let sections = sections.unwrap_or_default();
        let outcome = if self.provider_error() {
            ResponseOutcome::ProviderError
        } else if self.damaged {
            ResponseOutcome::Incomplete
        } else if failed && !self.ready() {
            return sections;
        } else if missing {
            self.damage(capture, ts_us, "missing generation");
            ResponseOutcome::Incomplete
        } else {
            ResponseOutcome::Complete
        };
        let usage = self.completion.usage(capture);
        let fields = std::mem::take(self.completion.fields());
        events.response_complete(&fields, usage.clone(), outcome.clone(), self.bytes);
        let extra_hash = store_extras(capture, fields.extra);
        capture.inputs.push(ParsedEvent::ResponseComplete {
            ts_us,
            sections,
            outcome,
            usage,
            extra_hash,
            response_id: fields.id,
            response_created: fields.created,
            served_model: fields.model,
            finish_reason: fields.finish_reason,
            provider_message: None,
            res_bytes: self.bytes,
        });
        Vec::new()
    }
}
