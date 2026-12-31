use std::io::{self, Write};
use std::path::Path;

use serde_json::Value;
use threadline_store::{StepSource, UsageTotals};

use crate::escape_controls;
use crate::stats::{or_dash, token_counts};

const LINE_LENGTH: usize = 120;

pub fn show(root: &Path, turn_id: &str, full: bool) -> anyhow::Result<()> {
    let details = threadline_store::turn_details(root, turn_id)?;
    let mut out = io::stdout().lock();
    writeln!(out, "turn {}", details.turn.turn_id)?;
    writeln!(out, "session {}", details.turn.session_id)?;
    writeln!(
        out,
        "kind {}  sequence {}  status {}  end reason {}",
        details.turn.kind,
        details.turn.seq,
        details.turn.status,
        name(details.end_reason.as_deref())
    )?;
    writeln!(
        out,
        "started {}  ended {}",
        details.started_ts_us,
        or_dash(details.ended_ts_us)
    )?;
    writeln!(out, "recalled steps {}", or_dash(details.recalled_steps))?;
    for group in &details.groups {
        writeln!(out)?;
        match &group.source {
            StepSource::Request {
                user_agent,
                retry_count,
                requested_model,
            } => writeln!(
                out,
                "request  model {}  retry count {}  user agent {}",
                name(requested_model.as_deref()),
                or_dash(*retry_count),
                name(user_agent.as_deref())
            )?,
            StepSource::Response {
                response_id,
                served_model,
                finish_reason,
                usage,
            } => {
                writeln!(
                    out,
                    "response {}  model {}  finish reason {}",
                    name(response_id.as_deref()),
                    name(served_model.as_deref()),
                    name(finish_reason.as_deref())
                )?;
                write_tokens(&mut out, "tokens", usage)?;
            }
        }
        for step in &group.steps {
            let text = step
                .content
                .as_deref()
                .map(|content| step_text(&step.kind, content, full));
            let content = shown(text.as_deref(), full);
            writeln!(out, "  {} {}  {content}", or_dash(step.seq), step.kind)?;
            for section in &step.sections {
                let text = section.content.as_deref().map(String::from_utf8_lossy);
                let content = shown(text.as_deref(), full);
                writeln!(out, "    {}  {content}", section.kind)?;
            }
        }
    }
    writeln!(out)?;
    write_tokens(&mut out, "turn tokens", &details.usage)?;
    out.flush()?;
    Ok(())
}

fn name(text: Option<&str>) -> String {
    or_dash(text.filter(|text| !text.is_empty()).map(escape_controls))
}

fn write_tokens(out: &mut impl Write, label: &str, usage: &UsageTotals) -> io::Result<()> {
    write!(out, "{label}")?;
    for (name, count) in token_counts(usage) {
        write!(out, "  {name} {count}")?;
    }
    writeln!(out)
}

fn step_text(kind: &str, content: &[u8], full: bool) -> String {
    let content = String::from_utf8_lossy(content);
    match kind {
        "ToolCall" => match content.split_once('\n') {
            Some((tool, arguments)) if full => format!("{tool}({arguments})"),
            Some((tool, arguments)) => format!("{tool}({})", summarize_arguments(arguments)),
            None => content.into_owned(),
        },
        "UserMessage" | "SystemMessage" | "ToolResult" => {
            shorten_attachments(&content).unwrap_or_else(|| content.into_owned())
        }
        _ => content.into_owned(),
    }
}

fn shown(text: Option<&str>, full: bool) -> String {
    match text {
        None => "-".to_owned(),
        Some(text) if full => indented(text),
        Some(text) => one_line(text),
    }
}

/// Show attachments by type in content stored as a JSON array of message parts.
/// Return `None` for any other content, which must be shown as stored.
pub fn shorten_attachments(content: &str) -> Option<String> {
    let Value::Array(parts) = serde_json::from_str(content).ok()? else {
        return None;
    };
    let mut lines = Vec::with_capacity(parts.len());
    for part in &parts {
        let part = part.as_object()?;
        let kind = part.get("type")?.as_str()?;
        let data = match kind {
            "text" => {
                let known = |name: &String| ["type", "text", "cache_control"].contains(&&**name);
                if !part.keys().all(known) {
                    return None;
                }
                lines.push(part.get("text")?.as_str()?.to_owned());
                continue;
            }
            "image" | "document" => "source",
            "image_url" | "input_audio" | "file" => kind,
            _ => return None,
        };
        part.get(data)?;
        lines.push(format!("[{kind}]"));
    }
    (!lines.is_empty()).then(|| lines.join("\n"))
}

/// The size of written content instead of the content itself, so that the
/// other arguments stay visible.
fn summarize_arguments(arguments: &str) -> String {
    let Ok(Value::Object(fields)) = serde_json::from_str(arguments) else {
        return arguments.to_owned();
    };
    let fields: Vec<_> = fields
        .iter()
        .map(|(name, value)| match value {
            Value::String(text) if name == "content" => format!("{name}={} bytes", text.len()),
            Value::String(text) => format!("{name}={text}"),
            Value::Array(items) => format!("{name}={} items", items.len()),
            Value::Object(fields) => format!("{name}={} fields", fields.len()),
            other => format!("{name}={other}"),
        })
        .collect();
    fields.join(" ")
}

fn one_line(text: &str) -> String {
    let escaped = escape_controls(text);
    match escaped.char_indices().nth(LINE_LENGTH) {
        Some((end, _)) => format!("{}...", &escaped[..end]),
        None => escaped,
    }
}

/// Keep line breaks and tabs. Further lines are indented, so recorded text
/// cannot look like the start of another step.
fn indented(text: &str) -> String {
    let mut shown = String::with_capacity(text.len());
    for character in text.chars() {
        match character {
            '\n' => shown.push_str("\n      "),
            '\t' => shown.push('\t'),
            _ if character.is_control() => shown.extend(character.escape_default()),
            _ => shown.push(character),
        }
    }
    shown
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_known_attachments_are_shortened() {
        let parts = r#"[{"type":"text","text":"look"},{"type":"image_url","image_url":{"url":"data:"}},{"type":"text","text":"here"}]"#;
        assert_eq!(
            shorten_attachments(parts).as_deref(),
            Some("look\n[image_url]\nhere")
        );
        for (parts, shown) in [
            (
                r#"[{"type":"image_url","image_url":{"url":"data:"}}]"#,
                "[image_url]",
            ),
            (
                r#"[{"type":"image","source":{"data":"AA=="}},{"type":"document","source":{}}]"#,
                "[image]\n[document]",
            ),
            (
                r#"[{"type":"text","text":"look","cache_control":{"type":"ephemeral"}},{"type":"file","file":{}}]"#,
                "look\n[file]",
            ),
        ] {
            assert_eq!(shorten_attachments(parts).as_deref(), Some(shown));
        }
        for text in [
            r#"[{"type":"text","text":"ok"},{"type":"result","value":42}]"#,
            r#"[{"type":"text","text":"ok","source":"a.txt"},{"type":"image"}]"#,
            r#"[{"type":"image"}]"#,
            r#"[{"type":"function","function":{"name":"read"}}]"#,
            "[1,2]",
            "[]",
            "null",
            "[plain",
            "",
        ] {
            assert_eq!(shorten_attachments(text), None, "{text}");
        }
    }

    #[test]
    fn a_shortened_call_keeps_its_arguments_visible() {
        let call = |content: &[u8], full| step_text("ToolCall", content, full);
        let written = b"write\n{\"content\":\"a long file\",\"edits\":[1,2],\"limit\":3,\"options\":{\"a\":1},\"path\":\"a.txt\"}";
        assert_eq!(
            call(written, false),
            "write(content=11 bytes edits=2 items limit=3 options=1 fields path=a.txt)"
        );
        assert_eq!(call(b"read\n{\"path\":", false), "read({\"path\":)");
        assert_eq!(
            call(b"read\n{\"path\":\"a\"}", true),
            "read({\"path\":\"a\"})"
        );
    }

    #[test]
    fn a_line_is_cut_after_120_characters() {
        let line = "é".repeat(120);
        assert_eq!(one_line(&line), line);
        assert_eq!(one_line(&format!("{line}x")), format!("{line}..."));
    }

    #[test]
    fn control_characters_are_escaped_in_both_forms() {
        let text = step_text("Prose", b"a\n\tb\r\x1b[2J\xff", false);
        assert_eq!(shown(Some(&text), false), "a\\n\\tb\\r\\u{1b}[2J\u{fffd}");
        assert_eq!(
            shown(Some(&text), true),
            "a\n      \tb\\r\\u{1b}[2J\u{fffd}"
        );
        assert_eq!(shown(None, true), "-");
    }
}
