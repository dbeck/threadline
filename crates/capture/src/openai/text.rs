const CLAUDE_CODE_COMPACTION_OPENING: &str = "CRITICAL: Respond with TEXT ONLY";
const CLAUDE_CODE_COMPACTION: &str =
    "Your task is to create a detailed summary of the conversation so far";

const PI_CHECKPOINT_OPENING: &str = "# Conversation\n";
const PI_CHECKPOINT_INSTRUCTIONS: &str = "\n# Instructions\n";
const PI_CHECKPOINT: &str = "Create a concise checkpoint";

const CLAUDE_CODE_SUGGESTION_OPENING: &str = "[SUGGESTION MODE:";
const CLAUDE_CODE_RECAP_OPENING: &str = "The user stepped away and is coming back. Recap";

pub(super) fn side_instruction(text: &str) -> bool {
    let text = text.trim_start();
    text.starts_with(CLAUDE_CODE_SUGGESTION_OPENING) || text.starts_with(CLAUDE_CODE_RECAP_OPENING)
}

// Quoted instructions in carried history must not open a compaction turn.
pub(super) fn compaction_request(text: &str) -> bool {
    let text = text.trim_start();
    text.starts_with("/compact")
        || conversation_element(text).is_some_and(|(open, _, _)| open == 0)
        || (text.starts_with(CLAUDE_CODE_COMPACTION_OPENING)
            && text.contains(CLAUDE_CODE_COMPACTION))
        || (text.starts_with(PI_CHECKPOINT_OPENING)
            && text
                .rfind(PI_CHECKPOINT_INSTRUCTIONS)
                .is_some_and(|at| text[at..].contains(PI_CHECKPOINT)))
}

const CONVERSATION_OPEN: &str = "<conversation>";
const CONVERSATION_CLOSE: &str = "</conversation>";

// Serialized conversations can contain inline tag examples and unclosed code spans.
// Prefer delimiters on their own lines over quoted tags.
fn conversation_element(content: &str) -> Option<(usize, usize, usize)> {
    let lead = content.len() - content.trim_start().len();
    let open = content
        .match_indices(CONVERSATION_OPEN)
        .map(|(at, _)| at)
        .find(|&at| at == lead || alone_on_line(content, at, CONVERSATION_OPEN))?;
    let text_start = open + CONVERSATION_OPEN.len();
    let rest = &content[text_start..];
    let end = rest
        .match_indices(CONVERSATION_CLOSE)
        .map(|(at, _)| at)
        .find(|&at| alone_on_line(rest, at, CONVERSATION_CLOSE))
        .or_else(|| rest.rfind(CONVERSATION_CLOSE))?;
    Some((open, text_start, text_start + end))
}

fn alone_on_line(text: &str, at: usize, tag: &str) -> bool {
    let line_start = text[..at].rfind('\n').map_or(0, |newline| newline + 1);
    let line_end = text[at..]
        .find('\n')
        .map_or(text.len(), |newline| at + newline);
    text[line_start..line_end].trim() == tag
}

fn find_outside_code(text: &str, needle: &str) -> Option<usize> {
    let mut code_ticks = None;
    let mut cursor = 0;
    while cursor < text.len() {
        let rest = &text[cursor..];
        if rest.starts_with('`') {
            let ticks = rest.bytes().take_while(|byte| *byte == b'`').count();
            if code_ticks == Some(ticks) {
                code_ticks = None;
            } else if code_ticks.is_none() {
                code_ticks = Some(ticks);
            }
            cursor += ticks;
            continue;
        }
        if code_ticks.is_none() && rest.starts_with(needle) {
            return Some(cursor);
        }
        cursor += rest.chars().next().unwrap().len_utf8();
    }
    None
}

pub(super) fn runs(content: &str) -> Vec<(bool, &str)> {
    let mut runs = Vec::new();
    let mut rest = content;
    while let Some(open) = find_outside_code(rest, "<think>") {
        let after = &rest[open + "<think>".len()..];
        let Some((thinking, tail)) = after.split_once("</think>") else {
            break;
        };
        if open > 0 {
            runs.push((false, &rest[..open]));
        }
        if !thinking.is_empty() {
            runs.push((true, thinking));
        }
        rest = tail;
    }
    if !rest.is_empty() {
        runs.push((false, rest));
    }
    runs
}

const CLAUDE_CODE_CONTINUATION: &str =
    "This session is being continued from a previous conversation that ran out of context.";

pub(super) fn blocks(content: &str) -> Vec<(&'static str, &str)> {
    if let Some(summary) = content.trim_start().strip_prefix(CLAUDE_CODE_CONTINUATION) {
        return vec![("Summary", summary.trim_start())];
    }
    let mut blocks = Vec::new();
    if let Some((open, start, end)) = conversation_element(content) {
        blocks.push((open, "Conversation", &content[start..end]));
    }
    // A summary embedded in a notice is a quotation. A harness summary ends the message.
    if let Some(open) = find_outside_code(content, "<summary>") {
        let rest = &content[open + "<summary>".len()..];
        if let Some(end) = find_outside_code(rest, "</summary>")
            && rest[end + "</summary>".len()..].trim().is_empty()
        {
            blocks.push((open, "Summary", &rest[..end]));
        }
    }
    blocks.sort_by_key(|(at, _, _)| *at);
    blocks
        .into_iter()
        .map(|(_, kind, text)| (kind, text))
        .collect()
}
