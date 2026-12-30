use std::iter::once;

use serde::Deserialize;
use serde_json::Value;
use threadline_store::canonical::canonical;
use threadline_store::conversation::{
    Block, ParsedCapture, Request, RequestMessage, Run, SessionGroup, ThreadRef,
};

use super::content::{
    BlockContent, ContentBlock, block_text, is_blank, take_cache_control, take_string,
};
use crate::fields::{Fields, sanitize_request, store_fields, store_tools};
use crate::message::{join_text, prose_runs, tagged_blocks, text_message};
use crate::text;

#[derive(Deserialize)]
struct AnthropicRequest {
    model: Option<String>,
    system: Option<Content>,
    tools: Option<Vec<Fields>>,
    thread: Option<Fields>,
    messages: Vec<AnthropicMessage>,
    #[serde(flatten)]
    params: Fields,
}

#[derive(Deserialize)]
struct AnthropicMessage {
    role: String,
    content: Content,
    #[serde(flatten)]
    fields: Fields,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Content {
    Text(String),
    Blocks(Vec<Fields>),
}

impl Content {
    fn blocks(&self) -> &[Fields] {
        match self {
            Self::Text(_) => &[],
            Self::Blocks(blocks) => blocks,
        }
    }
}

pub(crate) fn split(body: Vec<u8>, capture: &mut ParsedCapture) -> Option<Request> {
    let mut input: AnthropicRequest = serde_json::from_slice(&body).ok()?;
    drop(body);
    sanitize_request(&mut input.params);
    let mut request = Request {
        cache_retention: cache_retention(&input).map(str::to_owned),
        group: claude_code_group(&input),
        model: input.model,
        params: store_fields(capture, "params", input.params),
        ..Default::default()
    };
    if let Some(thread) = input.thread {
        let object = Value::Object(thread);
        let text = |name: &str| Some(object.get(name)?.as_str()?.to_owned());
        request.thread = text("type").map(|kind| ThreadRef {
            kind,
            previous_message_id: text("previous_message_id"),
            object: object.clone(),
        });
        let context = object.to_string();
        request.provider_context_bytes = Some(context.len() as i64);
        request.provider_context = Some(capture.add_content("params", context));
    }
    if input.messages.is_empty() && !request.thread.as_ref().is_some_and(continues) {
        return None;
    }
    if let Some(tools) = input.tools {
        store_tools(capture, &mut request, tools)?;
    }
    if let Some(system) = input.system {
        system_messages(capture, "system", system, &mut request.messages)?;
    }
    let mut unknown = Vec::new();
    for message in input.messages {
        unknown.push(Value::Object(message.fields));
        split_message(
            capture,
            &message.role,
            message.content,
            &mut request.messages,
        )?;
    }
    if unknown
        .iter()
        .any(|fields| fields != &Value::Object(Fields::new()))
    {
        let extra = Fields::from_iter([("messages".into(), Value::Array(unknown))]);
        request.extra_hash = store_fields(capture, "extra", extra);
    }
    Some(request)
}

fn continues(thread: &ThreadRef) -> bool {
    let previous = thread.previous_message_id.as_deref().unwrap_or_default();
    thread.kind == "continue" && !previous.trim().is_empty()
}

fn split_message(
    capture: &mut ParsedCapture,
    role: &str,
    content: Content,
    messages: &mut Vec<RequestMessage>,
) -> Option<()> {
    match (role, content) {
        ("system", content) => system_messages(capture, "system_message", content, messages)?,
        ("user", Content::Text(text)) => {
            messages.push(text_message(
                capture,
                role.into(),
                text,
                true,
                Fields::new(),
            ));
        }
        ("user", Content::Blocks(blocks)) => user_messages(capture, blocks, messages)?,
        ("assistant", Content::Text(text)) => {
            let runs = prose_runs(capture, text::runs(&text));
            if !runs.is_empty() {
                let mut message = text_message(capture, role.into(), text, true, Fields::new());
                message.runs = runs;
                messages.push(message);
            }
        }
        ("assistant", Content::Blocks(blocks)) => {
            for (index, block) in blocks.into_iter().enumerate() {
                assistant_message(capture, index, block, messages)?;
            }
        }
        _ => return None,
    }
    Some(())
}

fn system_messages(
    capture: &mut ParsedCapture,
    role: &str,
    content: Content,
    messages: &mut Vec<RequestMessage>,
) -> Option<()> {
    match content {
        Content::Text(text) => {
            if !is_blank(&text) {
                messages.push(text_message(
                    capture,
                    role.into(),
                    text,
                    true,
                    Fields::new(),
                ));
            }
        }
        Content::Blocks(blocks) => {
            for block in blocks {
                if !block_text(&block).is_some_and(is_blank) {
                    messages.push(system_message(capture, role, block)?);
                }
            }
        }
    }
    Some(())
}

fn system_message(
    capture: &mut ParsedCapture,
    role: &str,
    mut block: Fields,
) -> Option<RequestMessage> {
    let kind = block.get("type")?.as_str()?.to_owned();
    if kind == "text" {
        block.remove("type");
        let text = take_string(&mut block, "text")?;
        return Some(text_message(capture, role.into(), text, true, block));
    }
    let marker = take_cache_control(&mut block);
    let content = Value::Object(block).to_string();
    let mut message = text_message(capture, role.into(), content, false, marker);
    message.runs[0].provider_type = Some(kind.clone());
    if matches!(kind.as_str(), "tool_addition" | "tool_removal") {
        message.blocks.push(Block {
            kind: "ToolDefinitions".into(),
            content_hash: message.content_hash.clone(),
            bytes: message.bytes,
            ..Default::default()
        });
    }
    Some(message)
}

fn user_messages(
    capture: &mut ParsedCapture,
    blocks: Vec<Fields>,
    messages: &mut Vec<RequestMessage>,
) -> Option<()> {
    if blocks.is_empty() {
        return None;
    }
    let is_result = |block: &Fields| block.get("type").is_some_and(|kind| kind == "tool_result");
    let has_results = blocks.iter().any(is_result);
    let mut input = Vec::new();
    for block in blocks {
        if is_result(&block) {
            user_input(capture, std::mem::take(&mut input), has_results, messages)?;
            messages.push(tool_result(capture, block)?);
        } else {
            input.push(block);
        }
    }
    user_input(capture, input, has_results, messages)
}

fn user_input(
    capture: &mut ParsedCapture,
    blocks: Vec<Fields>,
    has_results: bool,
    messages: &mut Vec<RequestMessage>,
) -> Option<()> {
    if blocks.is_empty() {
        return Some(());
    }
    // Reminders can precede an instruction in the same message.
    let has = |instruction: fn(&str) -> bool| blocks.iter().filter_map(block_text).any(instruction);
    let compaction_turn = has(text::compaction_request);
    let side_turn = !has_results && has(text::side_instruction);
    let mut fields = Fields::new();
    let (content, plain) = content_of(blocks, &mut fields)?;
    let mut message = text_message(capture, "user".into(), content, plain, fields);
    message.compaction_turn = compaction_turn;
    message.side_turn = side_turn;
    message.opens_turn = has_results.then_some(compaction_turn);
    messages.push(message);
    Some(())
}

fn tool_result(capture: &mut ParsedCapture, mut block: Fields) -> Option<RequestMessage> {
    block.remove("type");
    let id = take_string(&mut block, "tool_use_id").filter(|id| !id.trim().is_empty())?;
    let (content, plain) = match block.remove("content") {
        None | Some(Value::Null) => (String::new(), true),
        Some(content) => match serde_json::from_value(content).ok()? {
            Content::Text(text) => (text, true),
            Content::Blocks(blocks) if blocks.is_empty() => (String::new(), true),
            Content::Blocks(blocks) => content_of(blocks, &mut block)?,
        },
    };
    let mut message = text_message(capture, "tool".into(), content, plain, block);
    message.tool_call_id = Some(id);
    Some(message)
}

fn content_of(mut blocks: Vec<Fields>, fields: &mut Fields) -> Option<(String, bool)> {
    let mut mixed = false;
    for block in &blocks {
        let kind = block.get("type")?.as_str()?;
        if kind == "text" {
            block_text(block)?;
        }
        mixed |= kind != "text";
    }
    if !mixed {
        return Some((join_text(blocks, fields)??, true));
    }
    let markers: Vec<_> = blocks.iter_mut().map(take_cache_control).collect();
    if markers.iter().any(|marker| !marker.is_empty()) {
        let markers = markers.into_iter().map(Value::Object).collect();
        fields.insert("content".into(), Value::Array(markers));
    }
    Some((serde_json::to_string(&blocks).ok()?, false))
}

fn assistant_message(
    capture: &mut ParsedCapture,
    index: usize,
    block: Fields,
    messages: &mut Vec<RequestMessage>,
) -> Option<()> {
    let block = ContentBlock::new(index, block)?;
    let text = block.text().map(str::to_owned);
    let contents = block.store(capture)?;
    if contents.is_empty() {
        return Some(());
    }
    let mut message = RequestMessage {
        role: "assistant".into(),
        ..Default::default()
    };
    for content in contents {
        match content {
            BlockContent::Call(call) => message.calls.push(call),
            BlockContent::Section(section) => {
                message.tool_call_id = section.call_id;
                message.runs.push(Run {
                    inline: section.kind == "InlineThinking",
                    content_hash: section.content_hash,
                    bytes: section.bytes,
                    kind: Some(section.kind),
                    provider_type: section.provider_type,
                    provider_id: section.provider_id,
                    provider_index: section.provider_index,
                    extra_hash: section.extra_hash,
                });
            }
        }
    }
    if let (None, [run]) = (&text, message.runs.as_slice()) {
        message.content_hash = run.content_hash.clone();
        message.bytes = run.bytes;
    } else {
        let text = text.unwrap_or_default();
        message.blocks = tagged_blocks(capture, &text);
        let text = canonical(&text);
        message.bytes = text.len() as i64;
        message.content_hash = capture.add_content("text", text);
    }
    messages.push(message);
    Some(())
}

fn cache_retention(input: &AnthropicRequest) -> Option<&'static str> {
    let marker = |fields: &Fields| {
        let marker = fields.get("cache_control")?;
        if marker.get("type")? != "ephemeral" {
            return None;
        }
        let long = marker.get("ttl").is_some_and(|ttl| ttl == "1h");
        Some(if long { "long" } else { "short" })
    };
    let result_marker = |block: &Fields| {
        if block.get("type")? != "tool_result" {
            return None;
        }
        let parts = block.get("content")?.as_array()?;
        parts.iter().find_map(|part| marker(part.as_object()?))
    };
    let messages = input.messages.iter().flat_map(|m| m.content.blocks());
    let system = input.system.iter().flat_map(Content::blocks);
    let tools = input.tools.iter().flatten();
    once(&input.params)
        .chain(messages)
        .chain(system)
        .chain(tools)
        .find_map(|fields| marker(fields).or_else(|| result_marker(fields)))
}

fn claude_code_group(input: &AnthropicRequest) -> Option<SessionGroup> {
    let encoded = input.params.get("metadata")?.get("user_id")?.as_str()?;
    let metadata: Value = serde_json::from_str(encoded).ok()?;
    let text = |name: &str| Some(metadata.get(name)?.as_str()?.to_owned());
    let session_id = text("session_id").filter(|id| !id.is_empty())?;
    let marked = |text: &str| {
        text.lines()
            .next()
            .and_then(|line| line.strip_prefix("x-anthropic-billing-header:"))
            .is_some_and(|header| {
                header
                    .split(';')
                    .any(|flag| flag.trim() == "cc_is_subagent=true")
            })
    };
    let subagent = match &input.system {
        Some(Content::Text(text)) => marked(text),
        Some(Content::Blocks(blocks)) => blocks.iter().filter_map(block_text).any(marked),
        None => false,
    };
    Some(SessionGroup {
        session_id,
        device_id: text("device_id"),
        account_uuid: text("account_uuid"),
        role: if subagent { "subagent" } else { "main" }.into(),
    })
}
