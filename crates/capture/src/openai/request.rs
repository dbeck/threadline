use serde::Deserialize;
use serde_json::value::RawValue;
use threadline_store::conversation::{HarnessIdentity, ParsedCapture, Request, RequestMessage};

use super::call::ToolCallDraft;
use crate::fields::{Fields, sanitize_request, store_extras, store_fields, store_tools};
use crate::message::{join_text, prose_runs, text_message};
use crate::text::{InlineSplitter, InlineThinking};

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
    tool_calls: Option<Vec<ToolCallDraft>>,
    tool_call_id: Option<String>,
    #[serde(flatten)]
    fields: Fields,
}

pub(crate) fn split(
    body: Vec<u8>,
    inline_thinking: InlineThinking,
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
        .map(|m| message(capture, m, inline_thinking))
        .collect::<Option<_>>()?;
    let mut request = Request {
        model: input.model,
        cache_retention: input.prompt_cache_retention,
        params: store_fields(capture, "params", input.params),
        messages,
        ..Default::default()
    };
    if let Some(tools) = input.tools {
        store_tools(capture, &mut request, tools)?;
    }
    let identity = input
        .prompt_cache_key
        .as_deref()
        .and_then(HarnessIdentity::from_cache_key);
    Some((request, identity))
}

fn message(
    capture: &mut ParsedCapture,
    mut message: OpenAiMessage,
    inline_thinking: InlineThinking,
) -> Option<RequestMessage> {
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
    let runs = (assistant && plain)
        .then(|| prose_runs(capture, InlineSplitter::new(inline_thinking).runs(&content)));
    let mut result = text_message(capture, message.role, content, plain, message.fields);
    if let Some(runs) = runs {
        result.runs = runs;
    }
    result.tool_call_id = message.tool_call_id;
    for (ordinal, draft) in calls.into_iter().enumerate() {
        let index = draft.index(ordinal);
        let (mut call, extra) = draft.store(capture, index)?;
        call.extra_hash = store_extras(capture, extra);
        result.calls.push(call);
    }
    Some(result)
}

fn content_of(raw: Box<RawValue>, fields: &mut Fields) -> Option<(String, bool)> {
    let raw = Box::<str>::from(raw);
    if raw.starts_with('"') {
        return Some((serde_json::from_str(&raw).ok()?, true));
    }
    let parts = serde_json::from_str(&raw).ok()?;
    Some(match join_text(parts, fields)? {
        Some(text) => (text, true),
        None => (raw.into_string(), false),
    })
}
