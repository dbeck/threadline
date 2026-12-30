use serde_json::Value;
use threadline_store::canonical::{call, canonical};
use threadline_store::conversation::{Block, Call, ParsedCapture, RequestMessage, Run, Section};

use crate::fields::{Fields, store_fields};
use crate::text;

/// Content that is not plain, such as mixed media, is stored as is and never
/// searched for tags or instructions.
pub(super) fn text_message(
    capture: &mut ParsedCapture,
    role: String,
    content: String,
    plain: bool,
    fields: Fields,
) -> RequestMessage {
    let tool = matches!(role.as_str(), "tool" | "function");
    let assistant = role == "assistant";
    let (stored, prose) = if plain && !tool {
        (canonical(&content), Some(content))
    } else {
        (content, None)
    };
    let mut result = RequestMessage {
        role,
        bytes: stored.len() as i64,
        content_hash: capture.add_content(if tool { "tool_output" } else { "text" }, stored),
        extra_hash: store_fields(capture, "extra", fields),
        ..Default::default()
    };
    if let Some(text) = &prose {
        if result.role == "user" {
            result.compaction_turn = text::compaction_request(text);
            result.side_turn = text::side_instruction(text);
        }
        result.blocks = tagged_blocks(capture, text);
    }
    if let Some(text) = prose.filter(|text| assistant && text.contains("<think>")) {
        result.runs = prose_runs(capture, &text);
    } else if tool || result.bytes > 0 {
        result.runs.push(Run {
            content_hash: result.content_hash.clone(),
            bytes: result.bytes,
            ..Default::default()
        });
    }
    result
}

pub(super) fn tagged_blocks(capture: &mut ParsedCapture, text: &str) -> Vec<Block> {
    text::blocks(text)
        .into_iter()
        .map(|(kind, block)| {
            let block = canonical(block);
            Block {
                kind: kind.into(),
                bytes: block.len() as i64,
                content_hash: capture.add_content("block", block),
                ..Default::default()
            }
        })
        .collect()
}

pub(super) fn prose_runs(capture: &mut ParsedCapture, text: &str) -> Vec<Run> {
    text::runs(text)
        .into_iter()
        .map(|(inline, run)| {
            let run = canonical(run);
            Run {
                inline,
                bytes: run.len() as i64,
                content_hash: capture.add_content("text", run),
                ..Default::default()
            }
        })
        .collect()
}

/// Joins text parts and leaves their other fields in `fields`. The inner value
/// is `None` for mixed media, and the outer value for an invalid part.
pub(super) fn join_text(parts: Vec<Fields>, fields: &mut Fields) -> Option<Option<String>> {
    if parts.is_empty() {
        return None;
    }
    let mut texts = Vec::new();
    let mut extras = Vec::new();
    let mut has_extras = false;
    for mut part in parts {
        let Value::String(kind) = part.remove("type")? else {
            return None;
        };
        if kind.is_empty() {
            return None;
        }
        if kind == "text" {
            let Value::String(text) = part.remove("text")? else {
                return None;
            };
            texts.push(text);
        }
        has_extras |= !part.is_empty();
        extras.push(Value::Object(part));
    }
    if texts.len() != extras.len() {
        return Some(None);
    }
    if has_extras {
        fields.insert("content".into(), Value::Array(extras));
    }
    Some(Some(texts.join("\n")))
}

pub(super) fn store_call(
    capture: &mut ParsedCapture,
    provider_id: String,
    name: String,
    arguments: &str,
    provider_type: Option<String>,
    index: i64,
) -> Option<Call> {
    if provider_id.trim().is_empty() || name.trim().is_empty() || index < 0 {
        return None;
    }
    let content = call(&name, arguments);
    Some(Call {
        provider_id,
        name,
        index,
        provider_type,
        bytes: content.len() as i64,
        content_hash: capture.add_content("call", content),
        extra_hash: None,
    })
}

pub(super) const INCOMPLETE_CALL: &str = "incomplete tool call";

pub(super) fn call_section(call: &Call) -> Section {
    Section {
        kind: "ToolCall".into(),
        content_hash: call.content_hash.clone(),
        bytes: call.bytes,
        provider_id: Some(call.provider_id.clone()),
        provider_index: Some(call.index),
        provider_type: call.provider_type.clone(),
        ..Default::default()
    }
}
