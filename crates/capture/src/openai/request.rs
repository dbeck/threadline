use serde::Deserialize;
use serde_json::{Map, Value, value::RawValue};
use threadline_store::canonical::{call, canonical};
use threadline_store::conversation::{
    Block, Call, HarnessIdentity, ParsedCapture, Request, RequestMessage, Run,
};

use super::text;

type Fields = Map<String, Value>;

#[derive(Deserialize)]
struct OpenAiRequest {
    model: Option<String>,
    prompt_cache_key: Option<String>,
    prompt_cache_retention: Option<String>,
    tools: Option<Vec<Fields>>,
    messages: Vec<OpenAiMessage>,
    #[serde(flatten)]
    params: Fields,
}

#[derive(Deserialize)]
struct OpenAiMessage {
    role: String,
    content: Option<Box<RawValue>>,
    tool_calls: Option<Vec<Fields>>,
    tool_call_id: Option<String>,
    #[serde(flatten)]
    fields: Fields,
}

fn sanitize_request(fields: &mut Fields) {
    if let Some(Value::Array(servers)) = fields.get_mut("mcp_servers") {
        for server in servers {
            if let Some(token) = server.get_mut("authorization_token") {
                *token = Value::String("[REDACTED]".into());
            }
        }
    }
}

pub(super) fn split(
    body: Vec<u8>,
    capture: &mut ParsedCapture,
) -> Option<(Request, Option<HarnessIdentity>)> {
    let mut input: OpenAiRequest = serde_json::from_slice(&body).ok()?;
    drop(body);
    sanitize_request(&mut input.params);
    if input.messages.is_empty() {
        return None;
    }
    let messages = input
        .messages
        .into_iter()
        .map(|m| message(capture, m))
        .collect::<Option<_>>()?;
    let mut request = Request {
        model: input.model,
        cache_retention: input.prompt_cache_retention,
        params: store_fields(capture, "params", input.params),
        messages,
        ..Default::default()
    };
    if let Some(tools) = input.tools {
        let tools = serde_json::to_string(&tools).ok()?;
        request.tools_bytes = Some(tools.len() as i64);
        request.tools = Some(capture.add_content("tools", tools));
    }
    let identity = input
        .prompt_cache_key
        .as_deref()
        .and_then(HarnessIdentity::from_cache_key);
    Some((request, identity))
}

fn store_fields(capture: &mut ParsedCapture, kind: &str, fields: Fields) -> Option<String> {
    (!fields.is_empty()).then(|| capture.add_content(kind, Value::Object(fields).to_string()))
}

fn message(capture: &mut ParsedCapture, mut message: OpenAiMessage) -> Option<RequestMessage> {
    let role = message.role.as_str();
    let tool = matches!(role, "tool" | "function");
    let assistant = role == "assistant";
    if !(tool || assistant || matches!(role, "user" | "system" | "developer")) {
        return None;
    }
    if role == "tool"
        && message
            .tool_call_id
            .as_deref()
            .is_none_or(|id| id.trim().is_empty())
    {
        return None;
    }
    let calls = message.tool_calls.unwrap_or_default();
    if !assistant && !calls.is_empty() {
        return None;
    }
    let (content, plain) = match message.content {
        Some(value) => content_of(value, &mut message.fields)?,
        None if assistant && !calls.is_empty() => (String::new(), true),
        None => return None,
    };
    let (stored, prose) = if plain && !tool {
        (canonical(&content), Some(content))
    } else {
        (content, None)
    };
    let mut result = RequestMessage {
        role: message.role,
        bytes: stored.len() as i64,
        content_hash: capture.add_content(if tool { "tool_output" } else { "text" }, stored),
        tool_call_id: message.tool_call_id,
        extra_hash: store_fields(capture, "extra", message.fields),
        ..Default::default()
    };
    if let Some(text) = &prose {
        if result.role == "user" {
            result.compaction_turn = text::compaction_request(text);
            result.side_turn = text::side_instruction(text);
        }
        for (kind, block) in text::blocks(text) {
            let block = canonical(block);
            result.blocks.push(Block {
                kind: kind.into(),
                bytes: block.len() as i64,
                content_hash: capture.add_content("block", block),
                ..Default::default()
            });
        }
    }
    if let Some(text) = prose.filter(|text| assistant && text.contains("<think>")) {
        for (inline, run) in text::runs(&text) {
            let run = canonical(run);
            result.runs.push(Run {
                inline,
                bytes: run.len() as i64,
                content_hash: capture.add_content("text", run),
                ..Default::default()
            });
        }
    } else if tool || result.bytes > 0 {
        result.runs.push(Run {
            content_hash: result.content_hash.clone(),
            bytes: result.bytes,
            ..Default::default()
        });
    }
    for (index, fields) in calls.into_iter().enumerate() {
        result.calls.push(tool_call(capture, index, fields)?);
    }
    Some(result)
}

fn tool_call(capture: &mut ParsedCapture, ordinal: usize, mut fields: Fields) -> Option<Call> {
    let Value::String(provider_id) = fields.remove("id")? else {
        return None;
    };
    let Value::Object(mut function) = fields.remove("function")? else {
        return None;
    };
    let Value::String(name) = function.remove("name")? else {
        return None;
    };
    let Value::String(arguments) = function.remove("arguments")? else {
        return None;
    };
    let index = match fields.remove("index") {
        Some(index) => index.as_i64()?,
        None => ordinal as i64,
    };
    if provider_id.trim().is_empty() || name.trim().is_empty() || index < 0 {
        return None;
    }
    let provider_type = match fields.remove("type") {
        Some(Value::String(kind)) => Some(kind),
        None => None,
        _ => return None,
    };
    if !function.is_empty() {
        fields.insert("function".into(), Value::Object(function));
    }
    let content = call(&name, &arguments);
    Some(Call {
        provider_id,
        index,
        name,
        provider_type,
        bytes: content.len() as i64,
        content_hash: capture.add_content("call", content),
        extra_hash: store_fields(capture, "extra", fields),
    })
}

fn content_of(raw: Box<RawValue>, fields: &mut Fields) -> Option<(String, bool)> {
    let raw = Box::<str>::from(raw);
    if raw.starts_with('"') {
        return Some((serde_json::from_str(&raw).ok()?, true));
    }
    let parts: Vec<Fields> = serde_json::from_str(&raw).ok()?;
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
        // Mixed media is opaque. In particular, inline tags in its JSON are not prose.
        return Some((raw.into_string(), false));
    }
    if has_extras {
        fields.insert("content".into(), Value::Array(extras));
    }
    Some((texts.join("\n"), true))
}
