use serde::Deserialize;
use serde_json::{Value, json};
use threadline_store::canonical::canonical;
use threadline_store::conversation::{ParsedCapture, ParsedEvent, Section, Usage};

use super::call::ToolCallDraft;
use crate::completion::{self, CompletionFields};
use crate::exchange_events::ResponseText;
use crate::fields::{Fields, count, detail, store_extras};
use crate::message::{INCOMPLETE_CALL, call_section};
use crate::text::{InlineSplitter, InlineThinking};

#[derive(Deserialize)]
struct Frame {
    id: Option<String>,
    created: Option<i64>,
    model: Option<String>,
    error: Option<Value>,
    usage: Option<Fields>,
    choices: Option<Vec<Choice>>,
    #[serde(flatten)]
    extra: Fields,
}

#[derive(Deserialize)]
struct Choice {
    index: Option<i64>,
    finish_reason: Option<String>,
    delta: Option<Delta>,
    message: Option<Delta>,
    #[serde(flatten)]
    extra: Fields,
}

#[derive(Deserialize)]
struct Delta {
    role: Option<String>,
    content: Option<String>,
    reasoning_content: Option<String>,
    reasoning: Option<String>,
    think: Option<String>,
    tool_calls: Option<Vec<ToolCallDraft>>,
    #[serde(flatten)]
    extra: Fields,
}

enum Item {
    Text {
        kind: &'static str,
        text: String,
        extra: Vec<Fields>,
    },
    Draft(i64, ToolCallDraft),
    Call(Section),
}

pub(crate) struct Completion {
    items: Vec<Item>,
    inline: InlineSplitter,
    fields: CompletionFields,
}

fn nonempty(value: Option<String>) -> Option<String> {
    value.filter(|s| !s.is_empty())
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
        if self.fields.provider_error {
            return Ok(());
        }
        // Resolve any repeats after the first finish with the final sections.
        let awaiting_finish = self.fields.finish_reason.is_none();
        self.collect(data, streaming, text)?;
        if streaming && awaiting_finish && self.fields.finish_reason.is_some() {
            self.finish(capture, ts_us, text)?;
        }
        Ok(())
    }

    // A call occupies the position of its first fragment, even when other
    // calls and prose arrive before its final argument.
    fn finish(
        &mut self,
        capture: &mut ParsedCapture,
        ts_us: i64,
        text: &mut ResponseText,
    ) -> Result<(), &'static str> {
        if !self
            .items
            .iter()
            .any(|item| matches!(item, Item::Draft(..)))
        {
            return Ok(());
        }
        let reason = self.fields.finish_reason.as_deref();
        let finished = reason.is_some_and(|reason| reason != "length");
        let mut valid = true;
        let mut ordered = Vec::new();
        for item in std::mem::take(&mut self.items) {
            let Item::Draft(index, draft) = item else {
                ordered.push(item);
                continue;
            };
            if draft.cut_off(finished) {
                valid = false;
                continue;
            }
            let arguments = draft.arguments().to_owned();
            let Some((mut call, extra)) = draft.store(capture, index) else {
                valid = false;
                continue;
            };
            if ordered.iter().any(|item| {
                matches!(item, Item::Call(section)
                if section.provider_index == Some(index)
                   && section.provider_id.as_ref() == Some(&call.provider_id)
                   && section.content_hash == call.content_hash)
            }) {
                continue;
            }
            call.extra_hash = store_extras(capture, extra);
            ordered.push(Item::Call(call_section(&call)));
            text.call(&call, arguments);
            capture.inputs.push(ParsedEvent::ToolCall { ts_us, call });
        }
        self.items = ordered;
        valid.then_some(()).ok_or(INCOMPLETE_CALL)
    }

    fn sections(
        &mut self,
        capture: &mut ParsedCapture,
        text: &mut ResponseText,
    ) -> Option<Vec<Section>> {
        self.flush_inline(text);
        let sections = std::mem::take(&mut self.items)
            .into_iter()
            .filter_map(|item| match item {
                Item::Call(section) => Some(section),
                Item::Text { kind, text, extra } => {
                    let text = canonical(&text);
                    if text.is_empty() {
                        for fields in extra {
                            let choices = json!([{"message":fields}]);
                            let frame = Fields::from_iter([("choices".into(), choices)]);
                            self.fields.extra.push(frame);
                        }
                        return None;
                    }
                    Some(Section {
                        kind: kind.into(),
                        bytes: text.len() as i64,
                        content_hash: capture.add_content("section", text),
                        extra_hash: store_extras(capture, extra),
                        ..Default::default()
                    })
                }
                Item::Draft(..) => unreachable!("calls must precede response sections"),
            })
            .collect();
        Some(sections)
    }

    fn usage(&mut self, capture: &mut ParsedCapture) -> Option<Usage> {
        let mut fields = std::mem::take(&mut self.fields.usage);
        if fields.is_empty() {
            return None;
        }
        let usage = Usage {
            prompt_tokens: count(&mut fields, "prompt_tokens"),
            completion_tokens: count(&mut fields, "completion_tokens"),
            total_tokens: count(&mut fields, "total_tokens"),
            reasoning_tokens: detail(&mut fields, "completion_tokens_details", "reasoning_tokens"),
            cached_tokens: detail(&mut fields, "prompt_tokens_details", "cached_tokens"),
            cache_write_tokens: count(&mut fields, "cache_write_tokens"),
            cache_write_5m_tokens: count(&mut fields, "cache_write_5m_tokens"),
            cache_write_1h_tokens: count(&mut fields, "cache_write_1h_tokens"),
            extra_hash: store_extras(capture, fields),
        };
        (usage != Usage::default()).then_some(usage)
    }

    fn ended(&self, done: bool) -> bool {
        done
    }

    fn finished(&self) -> bool {
        self.fields.finish_reason.is_some()
    }

    fn fields(&mut self) -> &mut CompletionFields {
        &mut self.fields
    }

    fn provider_error(&self) -> bool {
        self.fields.provider_error
    }
}

impl Completion {
    pub fn new(inline_thinking: InlineThinking) -> Self {
        Self {
            items: Vec::new(),
            inline: InlineSplitter::new(inline_thinking),
            fields: CompletionFields::default(),
        }
    }

    fn collect(
        &mut self,
        data: &[u8],
        streaming: bool,
        text: &mut ResponseText,
    ) -> Result<(), &'static str> {
        let mut frame: Frame =
            serde_json::from_slice(data).map_err(|_| "invalid completion data")?;
        let metadata = frame.usage.is_some()
            || frame.id.is_some()
            || frame.model.is_some()
            || frame.created.is_some()
            || frame.choices.as_ref().is_some_and(Vec::is_empty);
        if let Some(id) = nonempty(frame.id) {
            self.fields.id = Some(id);
        }
        if let Some(model) = nonempty(frame.model) {
            self.fields.model = Some(model);
        }
        self.fields.created = frame.created.or(self.fields.created);
        if frame.error.is_some() {
            self.fields.provider_error = true;
            return Ok(());
        }
        if let Some(usage) = frame.usage {
            self.fields.usage.push(usage);
        }
        let Some(mut choice) = frame
            .choices
            .unwrap_or_default()
            .into_iter()
            .find(|c| c.index.unwrap_or(0) == 0)
        else {
            return if streaming && metadata {
                self.fields.extra.push(frame.extra);
                Ok(())
            } else {
                Err("missing completion choice")
            };
        };
        let delta = if streaming {
            choice.delta
        } else {
            choice.message
        };
        let reason = nonempty(choice.finish_reason);
        if let Some(delta) = delta {
            if delta
                .role
                .as_deref()
                .is_some_and(|r| r != "assistant" && !r.is_empty())
            {
                return Err("unexpected completion role");
            }
            let mut extra = delta.extra;
            let thinking = delta.reasoning_content.or(delta.reasoning).or(delta.think);
            if let Some(piece) = thinking.filter(|s| !s.is_empty()) {
                self.flush_inline(text);
                self.extend("Thinking", &piece, &mut extra, text);
            }
            if let Some(content) = delta.content {
                for (kind, piece) in self.inline.split(&content) {
                    self.extend(kind, &piece, &mut extra, text);
                }
            }
            if let Some(calls) = delta.tool_calls {
                for (ordinal, call) in calls.into_iter().enumerate() {
                    self.collect_call(call, ordinal, text)?;
                }
            }
            if !extra.is_empty() {
                choice.extra.insert(
                    if streaming { "delta" } else { "message" }.into(),
                    Value::Object(extra),
                );
            }
        } else if !streaming || reason.is_none() {
            return Err("missing completion message");
        }
        if !choice.extra.is_empty() {
            frame.extra.insert(
                "choices".into(),
                Value::Array(vec![Value::Object(choice.extra)]),
            );
        }
        if !frame.extra.is_empty() && self.fields.extra.last() != Some(&frame.extra) {
            self.fields.extra.push(frame.extra);
        }
        if reason.is_some() {
            self.fields.finish_reason = reason;
        }
        Ok(())
    }

    fn extend(
        &mut self,
        kind: &'static str,
        piece: &str,
        fields: &mut Fields,
        text: &mut ResponseText,
    ) {
        if piece.is_empty() {
            return;
        }
        text.append(kind, piece);
        match self.items.last_mut() {
            Some(Item::Text {
                kind: open,
                text,
                extra,
            }) if *open == kind => {
                text.push_str(piece);
                if !fields.is_empty() {
                    extra.push(std::mem::take(fields));
                }
            }
            _ => self.items.push(Item::Text {
                kind,
                text: piece.into(),
                extra: if fields.is_empty() {
                    vec![]
                } else {
                    vec![std::mem::take(fields)]
                },
            }),
        }
    }

    fn flush_inline(&mut self, text: &mut ResponseText) {
        if let Some((kind, piece)) = self.inline.take_pending() {
            self.extend(kind, &piece, &mut Fields::new(), text);
        }
    }

    fn collect_call(
        &mut self,
        delta: ToolCallDraft,
        ordinal: usize,
        text: &mut ResponseText,
    ) -> Result<(), &'static str> {
        let index = delta.index(ordinal);
        if index < 0 {
            return Err("invalid tool call index");
        }
        if let Some(Item::Draft(_, draft)) = self
            .items
            .iter_mut()
            .rev()
            .find(|item| matches!(item, Item::Draft(i, _) if *i == index))
            && delta.continues(draft)
        {
            let start = draft.arguments().len();
            draft.append(delta);
            let assembled = draft.arguments();
            text.append_arguments(&assembled[start..], assembled);
        } else {
            self.flush_inline(text);
            text.append_arguments(delta.arguments(), delta.arguments());
            self.items.push(Item::Draft(index, delta));
        }
        Ok(())
    }
}
