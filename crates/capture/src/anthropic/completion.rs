use std::collections::{BTreeMap, BTreeSet};

use serde::Deserialize;
use serde_json::{Value, json};
use threadline_store::conversation::{ParsedCapture, ParsedEvent, Section, Usage};

use super::content::{BlockContent, ContentBlock, is_call, take_string};
use crate::completion::{self, Completion as _, CompletionFields};
use crate::events::ResponseBlock;
use crate::exchange_events::ResponseText;
use crate::fields::{Fields, count, detail, store_extras};
use crate::message::{INCOMPLETE_CALL, call_section};
use crate::text::{InlineSplitter, InlineThinking};

const MALFORMED_BLOCK: &str = "malformed content block";

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Event {
    // A complete reply without streaming.
    Message(Message),
    MessageStart {
        message: Message,
    },
    ContentBlockStart {
        index: usize,
        content_block: Fields,
    },
    ContentBlockDelta {
        index: usize,
        delta: Fields,
    },
    ContentBlockStop {
        index: usize,
    },
    MessageDelta {
        delta: Fields,
        usage: Option<Fields>,
        #[serde(flatten)]
        extra: Fields,
    },
    MessageStop,
    Error,
    #[serde(other)]
    Unknown,
}

#[derive(Deserialize)]
struct Message {
    id: Option<String>,
    role: Option<String>,
    model: Option<String>,
    content: Option<Vec<Fields>>,
    stop_reason: Option<String>,
    usage: Option<Fields>,
    #[serde(flatten)]
    extra: Fields,
}

struct BlockDraft {
    fields: Fields,
    input: Option<String>,
    /// Splits the text for scripts like the text of an OpenAI answer.
    inline: InlineSplitter,
    unknown: Vec<Value>,
    malformed: bool,
}

/// Records each block when it ends, so that an interruption loses only the
/// block in progress.
#[derive(Default)]
pub(crate) struct Completion {
    started: bool,
    indexes: BTreeSet<usize>,
    open: BTreeMap<usize, BlockDraft>,
    next_ordinal: usize,
    block_error: Option<&'static str>,
    stopped: bool,
    fields: CompletionFields,
}

impl completion::Completion for Completion {
    fn parse(
        &mut self,
        data: &[u8],
        streaming: bool,
        capture: &mut ParsedCapture,
        ts_us: i64,
        text: &mut ResponseText,
    ) -> Result<(), &'static str> {
        if self.stopped || self.fields.provider_error {
            return Ok(());
        }
        match serde_json::from_slice(data).map_err(|_| "invalid completion data")? {
            Event::Error => self.fields.provider_error = true,
            Event::Message(message) if !streaming => {
                let blocks = self.start(message)?.ok_or("missing completion message")?;
                for (index, block) in blocks.into_iter().enumerate() {
                    let block = BlockDraft::new(block, text);
                    self.store_block(index, block, true, capture, ts_us, text);
                }
                return self.stop(capture, ts_us, text);
            }
            _ if !streaming => return Err("missing completion message"),
            Event::Message(_) => return Err("unexpected completion message"),
            Event::Unknown => {}
            Event::MessageStart { message } => {
                if self.started {
                    return Err("repeated message start");
                }
                self.start(message)?;
            }
            _ if !self.started => return Err("missing message start"),
            Event::ContentBlockStart {
                index,
                content_block,
            } => {
                if !self.indexes.insert(index) {
                    return Err("repeated content block");
                }
                self.open
                    .insert(index, BlockDraft::new(content_block, text));
            }
            Event::ContentBlockDelta { index, delta } => {
                let block = self.open.get_mut(&index).ok_or("missing content block")?;
                block.append(delta, text);
            }
            Event::ContentBlockStop { index } => {
                let block = self.open.remove(&index).ok_or("missing content block")?;
                self.store_block(index, block, true, capture, ts_us, text);
            }
            Event::MessageDelta {
                mut delta,
                usage,
                extra,
            } => {
                if let Some(reason) = take_string(&mut delta, "stop_reason") {
                    self.fields.finish_reason = Some(reason);
                }
                self.fields.usage.extend(usage);
                self.fields.extra.extend([delta, extra]);
            }
            Event::MessageStop => return self.stop(capture, ts_us, text),
        }
        Ok(())
    }

    /// Stores the blocks the provider never ended, and reports the first block
    /// of the message that was cut off or malformed.
    fn finish(
        &mut self,
        capture: &mut ParsedCapture,
        ts_us: i64,
        text: &mut ResponseText,
    ) -> Result<(), &'static str> {
        for (index, block) in std::mem::take(&mut self.open) {
            self.store_block(index, block, false, capture, ts_us, text);
        }
        self.block_error.map_or(Ok(()), Err)
    }

    fn sections(&mut self, _: &mut ParsedCapture, _: &mut ResponseText) -> Option<Vec<Section>> {
        None
    }

    fn usage(&mut self, capture: &mut ParsedCapture) -> Option<Usage> {
        let mut fields = std::mem::take(&mut self.fields.usage);
        let cached_tokens = count(&mut fields, "cache_read_input_tokens");
        let cache_write_tokens = count(&mut fields, "cache_creation_input_tokens");
        // The provider counts cached input separately.
        let prompt_tokens = count(&mut fields, "input_tokens").map(|input| {
            input
                .saturating_add(cached_tokens.unwrap_or(0))
                .saturating_add(cache_write_tokens.unwrap_or(0))
        });
        let completion_tokens = count(&mut fields, "output_tokens");
        let usage = Usage {
            prompt_tokens,
            completion_tokens,
            total_tokens: prompt_tokens
                .zip(completion_tokens)
                .map(|(prompt, completion)| prompt.saturating_add(completion)),
            reasoning_tokens: detail(&mut fields, "output_tokens_details", "thinking_tokens"),
            cached_tokens,
            cache_write_tokens,
            cache_write_5m_tokens: detail(
                &mut fields,
                "cache_creation",
                "ephemeral_5m_input_tokens",
            ),
            cache_write_1h_tokens: detail(
                &mut fields,
                "cache_creation",
                "ephemeral_1h_input_tokens",
            ),
            extra_hash: store_extras(capture, fields),
        };
        (usage != Usage::default()).then_some(usage)
    }

    fn ended(&self, _: bool) -> bool {
        self.stopped
    }

    fn finished(&self) -> bool {
        self.stopped
    }

    fn fields(&mut self) -> &mut CompletionFields {
        &mut self.fields
    }

    fn provider_error(&self) -> bool {
        self.fields.provider_error
    }
}

impl Completion {
    fn stop(
        &mut self,
        capture: &mut ParsedCapture,
        ts_us: i64,
        text: &mut ResponseText,
    ) -> Result<(), &'static str> {
        self.stopped = true;
        self.finish(capture, ts_us, text)
    }

    fn start(&mut self, mut message: Message) -> Result<Option<Vec<Fields>>, &'static str> {
        if message.role.is_some_and(|role| role != "assistant") {
            return Err("unexpected completion role");
        }
        self.started = true;
        self.fields.id = message.id;
        self.fields.model = message.model;
        self.fields.finish_reason = message.stop_reason;
        self.fields.usage.extend(message.usage);
        message.extra.remove("type");
        self.fields.extra.push(message.extra);
        Ok(message.content)
    }

    fn store_block(
        &mut self,
        index: usize,
        mut block: BlockDraft,
        ended: bool,
        capture: &mut ParsedCapture,
        ts_us: i64,
        text: &mut ResponseText,
    ) {
        if block.malformed {
            self.block_error.get_or_insert(MALFORMED_BLOCK);
        }
        if let Some((kind, piece)) = block.inline.take_pending() {
            text.append(kind, &piece);
        }
        let input = block.input.clone();
        let mut source = None;
        let contents = block.finish(index, ended).and_then(|block| {
            source = text.enabled().then(|| block.source(input));
            block.store(capture).ok_or(MALFORMED_BLOCK)
        });
        let contents = match contents {
            Ok(contents) => contents,
            Err(detail) => {
                self.block_error.get_or_insert(detail);
                return;
            }
        };
        let (source_name, mut source_texts) = source.unwrap_or_default();
        source_texts.reverse();
        for content in contents {
            let source_text = source_texts.pop().unwrap_or_default();
            let (name, block) = match content {
                BlockContent::Section(section) => (None, section),
                BlockContent::Call(call) => {
                    text.call(&call, source_text.clone());
                    let section = Section {
                        extra_hash: call.extra_hash.clone(),
                        ..call_section(&call)
                    };
                    (Some(call.name), section)
                }
            };
            text.block(ResponseBlock {
                ordinal: self.next_ordinal,
                index: block.provider_index,
                kind: block.kind.clone(),
                provider_type: block.provider_type.clone(),
                content: source_text,
                id: block.provider_id.clone(),
                call_id: block.call_id.clone(),
                name: source_name.clone(),
            });
            capture.inputs.push(ParsedEvent::ResponseBlock {
                ts_us,
                ordinal: self.next_ordinal,
                name,
                block,
            });
            self.next_ordinal += 1;
        }
    }
}

impl BlockDraft {
    fn new(fields: Fields, text: &mut ResponseText) -> Self {
        let mut block = Self {
            fields,
            input: None,
            inline: InlineSplitter::new(InlineThinking::Auto),
            unknown: vec![],
            malformed: false,
        };
        for name in ["text", "thinking"] {
            if let Some(piece) = block.fields.get(name).and_then(Value::as_str) {
                let piece = piece.to_owned();
                block.report(name, &piece, text);
            }
        }
        block
    }

    /// Passes on a piece that belongs to the content of this block.
    fn report(&mut self, name: &str, piece: &str, text: &mut ResponseText) {
        if !text.enabled() || self.fields.get("type").and_then(Value::as_str) != Some(name) {
            return;
        }
        match name {
            "text" => {
                for (kind, piece) in self.inline.split(piece) {
                    text.append(kind, &piece);
                }
            }
            "thinking" => text.append("Thinking", piece),
            _ => {}
        }
    }

    fn append(&mut self, mut delta: Fields, text: &mut ResponseText) {
        let kind = delta.get("type").and_then(Value::as_str);
        match kind.unwrap_or_default() {
            "text_delta" => self.append_text("text", &mut delta, text),
            "thinking_delta" => self.append_text("thinking", &mut delta, text),
            "signature_delta" => self.append_text("signature", &mut delta, text),
            "input_json_delta" => match take_string(&mut delta, "partial_json") {
                Some(piece) => {
                    let input = self.input.get_or_insert_default();
                    input.push_str(&piece);
                    text.append_arguments(&piece, input);
                }
                None => self.malformed = true,
            },
            "citations_delta" => {
                let citations = self.fields.entry("citations").or_insert(json!([]));
                if citations.is_null() {
                    *citations = json!([]);
                }
                match (citations, delta.remove("citation")) {
                    (Value::Array(citations), Some(citation)) => citations.push(citation),
                    _ => self.malformed = true,
                }
            }
            "compaction_delta" => {
                self.malformed |= !delta.contains_key("content");
                delta.remove("type");
                self.fields.append(&mut delta);
            }
            _ => self.unknown.push(Value::Object(delta)),
        }
    }

    fn append_text(&mut self, name: &str, delta: &mut Fields, text: &mut ResponseText) {
        let Some(piece) = take_string(delta, name) else {
            self.malformed = true;
            return;
        };
        self.report(name, &piece, text);
        let earlier = take_string(&mut self.fields, name).unwrap_or_default();
        self.fields.insert(name.into(), (earlier + &piece).into());
    }

    fn finish(mut self, index: usize, ended: bool) -> Result<ContentBlock, &'static str> {
        let kind = self.fields.get("type").and_then(Value::as_str);
        let call = kind.is_some_and(is_call);
        if call && self.malformed {
            return Err(MALFORMED_BLOCK);
        }
        let input = self.input.unwrap_or_default();
        if !input.is_empty() {
            let input = match serde_json::from_str(&input) {
                Ok(input) => input,
                Err(error) if error.is_eof() => return Err(INCOMPLETE_CALL),
                Err(_) => Value::String(input),
            };
            self.fields.insert("input".into(), input);
        } else if call && !ended {
            // The start event has only a placeholder until the input arrives.
            let input = self.fields.get("input").unwrap_or(&Value::Null);
            if input.is_null() || *input == json!({}) {
                return Err(INCOMPLETE_CALL);
            }
        }
        ContentBlock::new(index, self.fields)
            .map(|block| block.with_unknown(self.unknown))
            .ok_or(MALFORMED_BLOCK)
    }
}
