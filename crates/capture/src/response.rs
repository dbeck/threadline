use std::io::Write;

use threadline_store::ContentWriter;
use threadline_store::conversation::{ParsedCapture, ParsedEvent, ResponseOutcome, Section};
use threadline_transport::events::{ContentHeaders, ResponseHeaders};

use crate::decode::ContentEncoding;
use crate::exchange::{DecodedBody, unparsed};
use crate::openai::completion::Completion;
use crate::sse::SseParser;

pub(super) struct Response {
    decoder: Option<Box<dyn ContentWriter>>,
    decoded: DecodedBody,
    stream: Option<SseParser>,
    completion: Completion,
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
        capture.inputs.push(ParsedEvent::UpstreamResponded {
            ts_us,
            status,
            streaming,
            content_encoding: coding.as_ref().and_then(ContentEncoding::normalized),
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
    pub fn start(method: &str, head: ResponseHead, capture: &mut ParsedCapture) -> Self {
        let ResponseHead {
            ts_us,
            status,
            streaming,
            coding,
        } = head;
        let decoded = DecodedBody::default();
        let bodyless = crate::decode::bodyless(method, status);
        let provider_error = status >= 400;
        let decoder = coding.as_ref().and_then(|encoding| {
            encoding
                .decoder(method, Some(status), Box::new(decoded.clone()))
                .ok()
        });
        let mut response = Self {
            decoder,
            decoded,
            bodyless,
            stream: streaming.then(SseParser::default),
            completion: Completion::default(),
            compressed: coding.is_some_and(|c| !c.is_identity()),
            damaged: false,
            bytes: 0,
        };
        response.completion.provider_error = provider_error;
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

    pub fn push(&mut self, bytes: &[u8], capture: &mut ParsedCapture, ts_us: i64) {
        self.bytes += bytes.len() as i64;
        if self.completion.provider_error {
            return;
        }
        let Some(decoder) = &mut self.decoder else {
            return;
        };
        let invalid = decoder.write_all(bytes).is_err();
        self.feed_stream(capture, ts_us);
        if invalid {
            self.damage(capture, ts_us, "invalid response encoding");
        }
    }

    fn feed_stream(&mut self, capture: &mut ParsedCapture, ts_us: i64) {
        let Some(stream) = &mut self.stream else {
            return;
        };
        let completion = &mut self.completion;
        let result = stream.feed(&self.decoded.0.take(), |data| {
            if completion.provider_error {
                return Ok(());
            }
            // Resolve any repeats after the first finish with the final sections.
            let awaiting_finish = completion.finish_reason.is_none();
            completion.parse(data, true)?;
            if awaiting_finish
                && completion.finish_reason.is_some()
                && !completion.finish_calls(capture, ts_us)
            {
                return Err("incomplete tool call");
            }
            Ok(())
        });
        if let Err(detail) = result {
            self.damage(capture, ts_us, detail);
        }
    }

    // A compressed stream can deliver [DONE] before its checksum or final block.
    pub fn ready(&self) -> bool {
        !self.compressed
            && !self.completion.provider_error
            && self.stream.as_ref().is_some_and(|s| s.done)
    }

    pub fn finish(mut self, capture: &mut ParsedCapture, ts_us: i64, failed: bool) -> Vec<Section> {
        if self.bodyless && self.bytes == 0 && !self.completion.provider_error {
            return Vec::new();
        }
        if !failed
            && !self.completion.provider_error
            && let Some(decoder) = self.decoder.take()
        {
            let invalid = decoder.finish().is_err();
            self.feed_stream(capture, ts_us);
            if invalid {
                self.damage(capture, ts_us, "incomplete response encoding");
            } else if let Some(stream) = &self.stream {
                if stream.truncated() {
                    self.damage(capture, ts_us, "truncated event stream");
                } else if !stream.done
                    && self.completion.finish_reason.is_none()
                    && !self.completion.provider_error
                {
                    self.damage(capture, ts_us, "missing stream completion");
                }
            } else if let Err(detail) = self.completion.parse(&self.decoded.0.take(), false) {
                self.damage(capture, ts_us, detail);
            }
        }
        let interrupted = failed || self.damaged || self.completion.provider_error;
        if !self.completion.finish_calls(capture, ts_us) && !interrupted {
            self.damage(capture, ts_us, "incomplete tool call");
        }
        let sections = self.completion.sections(capture);
        let outcome = if self.completion.provider_error {
            ResponseOutcome::ProviderError
        } else if self.damaged {
            ResponseOutcome::Incomplete
        } else if failed && !self.ready() {
            return sections;
        } else if sections.is_empty() {
            self.damage(capture, ts_us, "missing generation");
            ResponseOutcome::Incomplete
        } else {
            ResponseOutcome::Complete
        };
        let usage = self.completion.usage(capture);
        let extra_hash = self.completion.extra_hash(capture);
        capture.inputs.push(ParsedEvent::ResponseComplete {
            ts_us,
            sections,
            outcome,
            usage,
            extra_hash,
            response_id: self.completion.id,
            response_created: self.completion.created,
            served_model: self.completion.model,
            finish_reason: self.completion.finish_reason,
            provider_message: None,
            res_bytes: self.bytes,
        });
        Vec::new()
    }
}
