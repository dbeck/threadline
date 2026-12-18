use serde::Deserialize;
use serde_json::Value;
use threadline_store::canonical::canonical;
use threadline_store::conversation::{ParsedCapture, ParsedEvent, Section, Usage};

use super::{Fields, call::ToolCallDraft, store_extras, text::InlineSplitter};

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

#[derive(Default)]
pub(super) struct Completion {
    items: Vec<Item>,
    inline: InlineSplitter,
    pub id: Option<String>,
    pub created: Option<i64>,
    pub model: Option<String>,
    pub finish_reason: Option<String>,
    pub provider_error: bool,
    usage: Vec<Fields>,
    extra: Vec<Fields>,
}

fn nonempty(value: Option<String>) -> Option<String> {
    value.filter(|s| !s.is_empty())
}

impl Completion {
    pub fn parse(&mut self, data: &[u8], streaming: bool) -> Result<(), &'static str> {
        let mut frame: Frame =
            serde_json::from_slice(data).map_err(|_| "invalid completion data")?;
        let metadata = frame.usage.is_some()
            || frame.id.is_some()
            || frame.model.is_some()
            || frame.created.is_some()
            || frame.choices.as_ref().is_some_and(Vec::is_empty);
        if let Some(id) = nonempty(frame.id) {
            self.id = Some(id);
        }
        if let Some(model) = nonempty(frame.model) {
            self.model = Some(model);
        }
        self.created = frame.created.or(self.created);
        if frame.error.is_some() {
            self.provider_error = true;
            return Ok(());
        }
        if let Some(usage) = frame.usage {
            self.usage.push(usage);
        }
        let Some(mut choice) = frame
            .choices
            .unwrap_or_default()
            .into_iter()
            .find(|c| c.index.unwrap_or(0) == 0)
        else {
            return if streaming && metadata {
                self.extra.push(frame.extra);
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
                self.flush_inline();
                self.extend("Thinking", &piece, &mut extra);
            }
            if let Some(content) = delta.content {
                for (kind, piece) in self.inline.split(&content) {
                    self.extend(kind, &piece, &mut extra);
                }
            }
            if let Some(calls) = delta.tool_calls {
                for (ordinal, call) in calls.into_iter().enumerate() {
                    self.collect_call(call, ordinal)?;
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
        if !frame.extra.is_empty() && self.extra.last() != Some(&frame.extra) {
            self.extra.push(frame.extra);
        }
        if reason.is_some() {
            self.finish_reason = reason;
        }
        Ok(())
    }

    fn extend(&mut self, kind: &'static str, piece: &str, fields: &mut Fields) {
        if piece.is_empty() {
            return;
        }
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

    fn flush_inline(&mut self) {
        if let Some((kind, piece)) = self.inline.take_pending() {
            self.extend(kind, &piece, &mut Fields::new());
        }
    }

    fn collect_call(&mut self, delta: ToolCallDraft, ordinal: usize) -> Result<(), &'static str> {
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
            draft.append(delta);
        } else {
            self.flush_inline();
            self.items.push(Item::Draft(index, delta));
        }
        Ok(())
    }

    // A call occupies the position of its first fragment, even when other
    // calls and prose arrive before its final argument.
    pub fn finish_calls(&mut self, capture: &mut ParsedCapture, ts_us: i64) -> bool {
        if !self
            .items
            .iter()
            .any(|item| matches!(item, Item::Draft(..)))
        {
            return true;
        }
        let mut valid = true;
        let mut ordered = Vec::new();
        for item in std::mem::take(&mut self.items) {
            let Item::Draft(index, draft) = item else {
                ordered.push(item);
                continue;
            };
            if draft.incomplete_arguments() {
                valid = false;
                continue;
            }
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
            ordered.push(Item::Call(Section {
                kind: "ToolCall".into(),
                content_hash: call.content_hash.clone(),
                bytes: call.bytes,
                provider_id: Some(call.provider_id.clone()),
                provider_index: Some(call.index),
                provider_type: call.provider_type.clone(),
                ..Default::default()
            }));
            capture.inputs.push(ParsedEvent::ToolCall { ts_us, call });
        }
        self.items = ordered;
        valid
    }

    pub fn sections(&mut self, capture: &mut ParsedCapture) -> Vec<Section> {
        self.flush_inline();
        std::mem::take(&mut self.items)
            .into_iter()
            .map(|item| match item {
                Item::Call(section) => section,
                Item::Text { kind, text, extra } => {
                    let text = canonical(&text);
                    Section {
                        kind: kind.into(),
                        bytes: text.len() as i64,
                        content_hash: capture.add_content("section", text),
                        extra_hash: store_extras(capture, extra),
                        ..Default::default()
                    }
                }
                Item::Draft(..) => unreachable!("calls must precede response sections"),
            })
            .collect()
    }

    pub fn extra_hash(&mut self, capture: &mut ParsedCapture) -> Option<String> {
        store_extras(capture, std::mem::take(&mut self.extra))
    }

    pub fn usage(&mut self, capture: &mut ParsedCapture) -> Option<Usage> {
        let mut fields = std::mem::take(&mut self.usage);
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
}

fn count(frames: &mut [Fields], name: &str) -> Option<i64> {
    frames
        .iter_mut()
        .filter_map(|fields| take_count(fields, name))
        .last()
}

fn take_count(fields: &mut Fields, name: &str) -> Option<i64> {
    let count = fields.get(name)?.as_i64()?;
    fields.remove(name);
    Some(count)
}

fn detail(frames: &mut [Fields], key: &str, name: &str) -> Option<i64> {
    frames
        .iter_mut()
        .filter_map(|fields| {
            let nested = fields.get_mut(key)?.as_object_mut()?;
            let value = take_count(nested, name);
            if nested.is_empty() {
                fields.remove(key);
            }
            value
        })
        .last()
}
