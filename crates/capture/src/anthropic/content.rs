use serde_json::{Value, json};
use threadline_store::canonical::canonical;
use threadline_store::conversation::{Call, ParsedCapture, Section};

use crate::fields::{Fields, store_fields};
use crate::message::{prose_runs, store_call};
use crate::text;

/// A complete content block. Responses and the requests that replay them must
/// store it identically, because history is matched by content hash.
pub(super) struct ContentBlock {
    index: i64,
    provider_type: String,
    fields: Fields,
    extra: Fields,
}

pub(super) enum BlockContent {
    Section(Section),
    Call(Call),
}

impl ContentBlock {
    pub fn new(index: usize, mut fields: Fields) -> Option<Self> {
        let provider_type = take_string(&mut fields, "type").filter(|kind| !kind.is_empty())?;
        Some(Self {
            index: index as i64,
            provider_type,
            fields,
            extra: Fields::new(),
        })
    }

    /// Keeps deltas of unknown types beside the content, out of its hash.
    pub fn with_unknown(mut self, deltas: Vec<Value>) -> Self {
        if !deltas.is_empty() {
            self.extra.insert("deltas".into(), Value::Array(deltas));
        }
        self
    }

    pub fn text(&self) -> Option<&str> {
        if self.provider_type != "text" {
            return None;
        }
        self.fields.get("text")?.as_str()
    }

    /// The name of the block and the text of each part that `store` returns, as
    /// the provider sent them. `input` holds the streamed input of a call.
    pub fn source(&self, input: Option<String>) -> (Option<String>, Vec<String>) {
        let text = |name| self.fields.get(name).and_then(Value::as_str);
        let contents = match self.provider_type.as_str() {
            "text" => text::runs(text("text").unwrap_or_default())
                .into_iter()
                .filter(|(_, run)| !is_blank(run))
                .map(|(_, run)| run.to_owned())
                .collect(),
            "thinking" => match text("thinking").filter(|text| !is_blank(text)) {
                Some(text) => vec![text.to_owned()],
                None => text("signature").map(opaque_block).into_iter().collect(),
            },
            "tool_use" => vec![input.filter(|input| !input.is_empty()).unwrap_or_else(|| {
                match self.fields.get("input") {
                    None | Some(Value::Null) => "{}".into(),
                    Some(input) => input.to_string(),
                }
            })],
            _ => {
                let mut block = self.fields.clone();
                block.insert("type".into(), self.provider_type.clone().into());
                vec![Value::Object(block).to_string()]
            }
        };
        (text("name").map(str::to_owned), contents)
    }

    /// Returns nothing for a block without content, and `None` for an invalid one.
    pub fn store(mut self, capture: &mut ParsedCapture) -> Option<Vec<BlockContent>> {
        match self.provider_type.as_str() {
            "text" => {
                let text = take_string(&mut self.fields, "text")?;
                let runs = prose_runs(capture, text::runs(&text));
                if runs.is_empty() {
                    return Some(vec![]);
                }
                self.fields.append(&mut self.extra);
                let mut extra_hash = store_fields(capture, "extra", self.fields);
                let sections = runs.into_iter().map(|run| {
                    BlockContent::Section(Section {
                        kind: if run.inline {
                            "InlineThinking"
                        } else {
                            "Prose"
                        }
                        .into(),
                        content_hash: run.content_hash,
                        bytes: run.bytes,
                        provider_index: Some(self.index),
                        provider_type: Some(self.provider_type.clone()),
                        extra_hash: extra_hash.take(),
                        ..Default::default()
                    })
                });
                Some(sections.collect())
            }
            "thinking" => {
                let text = take_string(&mut self.fields, "thinking").unwrap_or_default();
                let text = canonical(&text);
                if !text.is_empty() {
                    return Some(self.section(capture, "Thinking", text));
                }
                let signature = take_string(&mut self.fields, "signature");
                Some(match signature.filter(|value| !value.is_empty()) {
                    Some(value) => self.section(capture, "OpaqueThinking", opaque_block(&value)),
                    None => vec![],
                })
            }
            "tool_use" => {
                let id = take_string(&mut self.fields, "id")?;
                let name = take_string(&mut self.fields, "name")?;
                let input = match self.fields.remove("input") {
                    None | Some(Value::Null) => "{}".into(),
                    Some(input) => input.to_string(),
                };
                let kind = Some(self.provider_type);
                let mut call = store_call(capture, id, name, &input, kind, self.index)?;
                self.fields.append(&mut self.extra);
                call.extra_hash = store_fields(capture, "extra", self.fields);
                Some(vec![BlockContent::Call(call)])
            }
            _ => {
                let marker = take_cache_control(&mut self.fields);
                let mut block = std::mem::replace(&mut self.fields, marker);
                block.insert("type".into(), self.provider_type.clone().into());
                let id = |name| block.get(name).and_then(Value::as_str).map(str::to_owned);
                let kind = provider_kind(&self.provider_type);
                let provider_id = id("id").filter(|_| kind == "ProviderToolCall");
                let call_id = id("tool_use_id").filter(|_| kind == "ProviderToolResult");
                let mut sections = self.section(capture, kind, Value::Object(block).to_string());
                if let Some(BlockContent::Section(section)) = sections.first_mut() {
                    section.provider_id = provider_id;
                    section.call_id = call_id;
                }
                Some(sections)
            }
        }
    }

    fn section(
        mut self,
        capture: &mut ParsedCapture,
        kind: &str,
        content: String,
    ) -> Vec<BlockContent> {
        self.fields.append(&mut self.extra);
        vec![BlockContent::Section(Section {
            kind: kind.into(),
            bytes: content.len() as i64,
            content_hash: capture.add_content("section", content),
            provider_index: Some(self.index),
            provider_type: Some(self.provider_type),
            extra_hash: store_fields(capture, "extra", self.fields),
            ..Default::default()
        })]
    }
}

/// The text of a `text` block. Other types can have an unrelated `text` field.
pub(super) fn block_text(block: &Fields) -> Option<&str> {
    if block.get("type")? != "text" {
        return None;
    }
    block.get("text")?.as_str()
}

pub(super) fn is_blank(text: &str) -> bool {
    canonical(text).is_empty()
}

/// Clients move this marker between requests, so it must not affect a hash.
pub(super) fn take_cache_control(fields: &mut Fields) -> Fields {
    fields.remove_entry("cache_control").into_iter().collect()
}

pub(super) fn take_string(fields: &mut Fields, name: &str) -> Option<String> {
    let Value::String(value) = fields.get_mut(name)? else {
        return None;
    };
    let value = std::mem::take(value);
    fields.remove(name);
    Some(value)
}

fn opaque_block(signature: &str) -> String {
    json!({"type": "thinking", "thinking": "", "signature": signature}).to_string()
}

/// Whether a block of this type calls a tool of the client or the provider.
pub(super) fn is_call(provider_type: &str) -> bool {
    provider_type == "tool_use" || provider_kind(provider_type) == "ProviderToolCall"
}

fn provider_kind(provider_type: &str) -> &'static str {
    match provider_type {
        "server_tool_use" | "mcp_tool_use" => "ProviderToolCall",
        "web_search_tool_result"
        | "web_fetch_tool_result"
        | "code_execution_tool_result"
        | "bash_code_execution_tool_result"
        | "text_editor_code_execution_tool_result"
        | "tool_search_tool_result"
        | "mcp_tool_result"
        | "advisor_tool_result" => "ProviderToolResult",
        "compaction" => "ProviderCompaction",
        "fallback" => "ProviderFallback",
        "redacted_thinking" => "RedactedThinking",
        "document" => "ProviderDocument",
        "search_result" => "ProviderSearchResult",
        "container_upload" => "ProviderContainer",
        "browser_state" => "ProviderBrowserState",
        "tool_reference" => "ProviderToolReference",
        _ => "ProviderUnknown",
    }
}
