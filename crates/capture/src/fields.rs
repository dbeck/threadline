use serde_json::{Map, Value};
use threadline_store::conversation::{ParsedCapture, Request};

pub(super) type Fields = Map<String, Value>;

pub(super) fn store_fields(
    capture: &mut ParsedCapture,
    kind: &str,
    fields: Fields,
) -> Option<String> {
    (!fields.is_empty()).then(|| capture.add_content(kind, Value::Object(fields).to_string()))
}

// Keep changing extension values in provider order without retaining whole frames.
pub(super) fn store_extras(capture: &mut ParsedCapture, mut frames: Vec<Fields>) -> Option<String> {
    frames.retain(|fields| !fields.is_empty());
    frames.dedup();
    match frames.len() {
        0 => None,
        1 => store_fields(capture, "extra", frames.pop().unwrap()),
        _ => {
            let values = frames.into_iter().map(Value::Object).collect();
            Some(capture.add_content("extra", Value::Array(values).to_string()))
        }
    }
}

pub(super) fn store_tools(
    capture: &mut ParsedCapture,
    request: &mut Request,
    tools: Vec<Fields>,
) -> Option<()> {
    let tools = serde_json::to_string(&tools).ok()?;
    request.tools_bytes = Some(tools.len() as i64);
    request.tools = Some(capture.add_content("tools", tools));
    Some(())
}

pub(super) fn count(frames: &mut [Fields], name: &str) -> Option<i64> {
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

pub(super) fn detail(frames: &mut [Fields], key: &str, name: &str) -> Option<i64> {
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

pub(super) fn sanitize_request(fields: &mut Fields) {
    if let Some(Value::Array(servers)) = fields.get_mut("mcp_servers") {
        for server in servers {
            if let Some(token) = server.get_mut("authorization_token") {
                *token = Value::String("[REDACTED]".into());
            }
        }
    }
}
