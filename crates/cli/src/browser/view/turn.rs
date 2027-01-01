use std::collections::HashMap;

use anyhow::Context;
use serde_json::Value;
use threadline_capture::signature::Signature;
use threadline_store::ContextEntry;
use threadline_store::browser::StepRow;

use super::super::content::{
    MixedContent, can_hold_images, parse_mixed_content, pretty_json, render_compaction,
    render_markdown, render_mixed, starts_with_parts,
};
use super::*;

const PREVIEW: u64 = 2048;
const TOOL_PREVIEW: u64 = 16 * 1024;
const CONTEXT_PREVIEW: i64 = 50;

pub(super) const OPAQUE_THINKING: &str = "OpaqueThinking";
pub(super) const STEP_KINDS: [&str; 21] = [
    "UserContext",
    "UserMessage",
    "CompactionSummary",
    "Thinking",
    "InlineThinking",
    "ToolCall",
    "ToolResult",
    "Prose",
    "SystemMessage",
    "ProviderToolCall",
    "ProviderToolResult",
    "ProviderCompaction",
    "ProviderFallback",
    "RedactedThinking",
    OPAQUE_THINKING,
    "ProviderDocument",
    "ProviderSearchResult",
    "ProviderContainer",
    "ProviderBrowserState",
    "ProviderToolReference",
    "ProviderUnknown",
];

pub fn turn(
    store: &BrowserStore<'_>,
    id: &str,
    after: Option<i64>,
    kind: &str,
    direction: &str,
    size: usize,
) -> Result<Markup> {
    let summary = store.turn(id)?;
    let turn = &summary.turn;
    let mut steps = store.steps(id, after, kind, direction, size as i64 + 1)?;
    let next = (steps.len() > size)
        .then(|| steps[size - 1].seq)
        .flatten()
        .map(|seq| {
            format!("/turns/{id}?after={seq}&kind={kind}&direction={direction}&size={size}")
        });
    steps.truncate(size);
    let calls: Vec<_> = steps
        .iter()
        .filter(|step| matches!(step.kind.as_str(), "ToolCall" | "ProviderToolCall"))
        .map(|step| step.step_id.as_str())
        .collect();
    let mut results: HashMap<_, Vec<_>> = HashMap::new();
    for result in store.results(&turn.session_id, &calls)? {
        results
            .entry(result.parent_id.clone())
            .or_default()
            .push(result);
    }
    let opaque = store.opaque_thinking(id)?;
    let claude_code = is_claude_code(store, &turn.session_id)?;
    let session = format!("/sessions/{}", turn.session_id);
    let shown_size = size.to_string();
    let content = html! {
        (breadcrumbs(&[
            ("Overview", Some("/")), ("Sessions", Some("/sessions")),
            ("Session", Some(&session)), ("Turn", None),
        ]))
        h1 { (turn.kind) " turn " (turn.seq) }
        div class="badges" {
            (kind_badge(&turn.kind)) (badge(&turn.status))
            @if let Some(reason) = &turn.end_reason { (badge(reason)) }
        }
        (identity("Turn", id, None))
        p class="muted" {
            (timestamp(turn.started_ts_us))
            @if let Some(end) = turn.ended_ts_us { " → " (timestamp(end)) }
        }
        (usage(&summary.usage))
        @if !opaque.is_empty() {
            (opaque_summary(store, &opaque, if opaque.len() == 1 { "block" } else { "blocks" })?)
        }
        section aria-labelledby="steps-title" {
            h2 id="steps-title" { "Steps in model order" }
            form class="filters" method="get" {
                (filter("Kind", "kind", kind, &STEP_KINDS.map(|kind| (kind, kind))))
                (filter("Direction", "direction", direction, &[("request", "Request"), ("response", "Response")]))
                label {
                    "Page size"
                    select name="size" {
                        @for choice in ["25", "50", "100"] {
                            option value=(choice) selected[choice == shown_size] { (choice) }
                        }
                    }
                }
                button type="submit" { "Apply filters" }
            }
            @if steps.is_empty() { p class="empty" { "No steps match these filters." } }
            ol class="steps" {
                @for step in &steps {
                    li id={ "step-" (step.step_id) } class={ "step kind-" (step.kind.to_lowercase()) } {
                        (step_card(store, step, claude_code)?)
                        @for result in results.get(&Some(step.step_id.clone())).into_iter().flatten() {
                            section class="tool-result" aria-label="Tool result" { (result_card(store, result)?) }
                        }
                    }
                }
            }
            (next_link(next, "Next steps"))
        }
    };
    Ok(layout(store.root(), "Turn", content))
}

pub(super) fn is_claude_code(store: &BrowserStore<'_>, session_id: &str) -> Result<bool> {
    let user_agent = store.user_agent(session_id)?;
    Ok(user_agent.is_some_and(|agent| agent.starts_with("claude-cli")))
}

/// The full content of a step, which the script puts in place of the preview.
pub fn full_step_content(store: &BrowserStore<'_>, id: &str) -> Result<Markup> {
    let step = store.step(id)?;
    let hash = step.content_hash.context("the step has no content")?;
    let text = store
        .text_content(&hash, MAX_DISPLAYED)?
        .context("the content is too long to display or not text")?;
    if can_hold_images(&step.kind)
        && let Some(mixed) = parse_mixed_content(&text)
    {
        return Ok(render_mixed(&mixed, id));
    }
    Ok(render_text(&step.kind, &text))
}

enum Preview {
    /// The start of the text, or all of a short text or compaction summary.
    Text(String),
    Mixed {
        content: MixedContent,
        cut: bool,
    },
}

fn preview(store: &BrowserStore<'_>, kind: &str, hash: &str) -> Result<Option<Preview>> {
    if kind == "CompactionSummary"
        && let Some(text) = store.text_content(hash, MAX_DISPLAYED)?
    {
        return Ok(Some(Preview::Text(text)));
    }
    let limit = match kind {
        "ToolCall" | "ProviderToolResult" => TOOL_PREVIEW,
        _ => PREVIEW,
    };
    let Some(text) = store.preview(hash, limit)? else {
        return Ok(None);
    };
    if can_hold_images(kind)
        && starts_with_parts(&text)
        && let Some(whole) = store.text_content(hash, MAX_DISPLAYED)?
        && let Some(mut content) = parse_mixed_content(&whole)
    {
        let cut = content.shorten(limit as usize);
        return Ok(Some(Preview::Mixed { content, cut }));
    }
    Ok(Some(Preview::Text(text)))
}

fn step_preview(store: &BrowserStore<'_>, step: &StepRow) -> Result<Option<Preview>> {
    match &step.content_hash {
        Some(hash) => preview(store, &step.kind, hash),
        None => Ok(None),
    }
}

fn step_card(store: &BrowserStore<'_>, step: &StepRow, claude_code: bool) -> Result<Markup> {
    if step.kind == OPAQUE_THINKING {
        return opaque_card(store, step, claude_code);
    }
    if step.kind == "UserContext" {
        return Ok(html! {
            (step_head(step, "Open step"))
            (opening_context(store, &step.step_id, claude_code)?)
        });
    }
    let preview = step_preview(store, step)?;
    let shown = match &preview {
        Some(Preview::Text(text)) if is_provider_step(&step.kind) => {
            let provider_type = step.provider_type.as_deref().unwrap_or("unknown");
            let block: Option<Value> = serde_json::from_str(text).ok();
            let name = block.as_ref().and_then(|block| block["name"].as_str());
            html! {
                h3 class="tool-name" { (name.unwrap_or(provider_type)) }
                details class="provider-step" {
                    summary { "Show " (step.kind) " · " (provider_type) }
                    (render_text(&step.kind, text))
                }
            }
        }
        Some(Preview::Text(text)) => render_text(&step.kind, text),
        Some(Preview::Mixed { content, .. }) => render_mixed(content, &step.step_id),
        None => html! { p class="empty" { "No text content." } },
    };
    Ok(html! {
        (step_head(step, if step.kind == "ToolCall" { "Open call" } else { "Open step" }))
        div class="step-preview" data-preview { (shown) }
        (full_disclosure(step, &preview))
    })
}

/// A result shown under its call.
fn result_card(store: &BrowserStore<'_>, result: &StepRow) -> Result<Markup> {
    let preview = step_preview(store, result)?;
    Ok(html! {
        (step_head(result, "Open result"))
        div class="step-preview" data-preview {
            @match &preview {
                Some(Preview::Text(text)) => (verbatim(text)),
                Some(Preview::Mixed { content, .. }) => (render_mixed(content, &result.step_id)),
                None => p class="empty" { "No text content." },
            }
        }
        (full_disclosure(result, &preview))
    })
}

fn step_head(step: &StepRow, link: &str) -> Markup {
    html! {
        div class="step-head" {
            @if let Some(seq) = step.seq { span class="seq" { "#" (seq) } }
            (step_badges(step))
            a href={ "/steps/" (step.step_id) } { (link) }
        }
        div class="muted" {
            (timestamp(step.ts_us))
            @if let Some(bytes) = step.bytes { " · " (bytes) " bytes" }
        }
    }
}

pub(super) fn step_badges(step: &StepRow) -> Markup {
    html! {
        div class="badges" {
            (badge(&step.kind)) (badge(&step.direction))
            @if step.provenance != "observed" { (badge(&step.provenance)) }
            @if let Some(model) = &step.served_model { (badge(model)) }
            @if let Some(provider_type) = &step.provider_type { (badge(provider_type)) }
        }
    }
}

/// Offers the full content if the preview shows only its start. The script
/// loads it and hides the preview while it is open.
fn full_disclosure(step: &StepRow, preview: &Option<Preview>) -> Markup {
    let bytes = step.bytes.unwrap_or(0);
    let cut = match preview {
        Some(Preview::Text(text)) => bytes > text.len() as i64,
        Some(Preview::Mixed { cut, .. }) => *cut,
        None => bytes > 0,
    };
    html! {
        @if cut && bytes > MAX_DISPLAYED {
            p class="notice" {
                "This content is longer than 32 MiB. "
                a href={ "/steps/" (step.step_id) } { "Open step" } " to read it in parts."
            }
        } @else if cut {
            details class="full-content" data-full-url={ "/steps/" (step.step_id) "/content" } {
                summary { "Show full content · " (tokens(Some(bytes))) " bytes" }
                div data-full-target {
                    "Full content is available. "
                    a href={ "/steps/" (step.step_id) } { "Open step" }
                }
            }
        }
    }
}

fn is_provider_step(kind: &str) -> bool {
    kind.starts_with("Provider") || kind == "RedactedThinking"
}

pub(super) fn render_text(kind: &str, text: &str) -> Markup {
    match kind {
        "CompactionSummary" => render_compaction(text),
        "UserMessage" | "Thinking" | "InlineThinking" | "Prose" => render_markdown(text),
        "ToolCall" => {
            let (name, arguments) = text.split_once('\n').unwrap_or((text, "{}"));
            html! {
                h3 class="tool-name" { (name) }
                @if !arguments.is_empty() { (verbatim(&pretty_json(arguments))) }
            }
        }
        _ if is_provider_step(kind) || kind == OPAQUE_THINKING => verbatim(&pretty_json(text)),
        _ => verbatim(text),
    }
}

pub(super) fn verbatim(text: &str) -> Markup {
    // HTML drops the first line break in a `pre`.
    let line_break = text.starts_with(['\n', '\r']).then_some("\n");
    html! { pre class="text" tabindex="0" { (line_break.unwrap_or_default()) (text) } }
}

fn opening_context(store: &BrowserStore<'_>, step_id: &str, claude_code: bool) -> Result<Markup> {
    let count = store.context_entry_count(step_id)?;
    let entries = store.context_entries(step_id, None, CONTEXT_PREVIEW)?;
    let opaque = store.recalled_opaque_thinking(step_id)?;
    Ok(html! {
        details class="opening-context" {
            summary {
                "Show opening context · " (count) " steps"
                @if !opaque.is_empty() { " · " (opaque.len()) " opaque thinking" }
            }
            p class="muted" { "Recalled from earlier steps; these are not new executions." }
            @if !opaque.is_empty() {
                (opaque_summary(store, &opaque, if opaque.len() == 1 { "entry" } else { "entries" })?)
            }
            ol class="context-steps" {
                @for entry in &entries {
                    li class="context-step" {
                        div class="step-head" {
                            span class="seq" { "#" (entry.position) }
                            div class="badges" { (badge(&entry.kind)) (badge(&entry.provenance)) }
                            a href={ "/steps/" (entry.target_step_id) } { "Open step" }
                        }
                        (recalled_step(store, entry, claude_code)?)
                    }
                }
            }
            @if count > CONTEXT_PREVIEW {
                p class="context-more" {
                    "Showing the first " (CONTEXT_PREVIEW) " of " (count) " steps. "
                    a href={ "/steps/" (step_id) } { "Browse all context references" }
                }
            }
        }
    })
}

fn recalled_step(
    store: &BrowserStore<'_>,
    entry: &ContextEntry,
    claude_code: bool,
) -> Result<Markup> {
    if entry.kind == OPAQUE_THINKING {
        let signature = signature(store, &entry.content_hash)?;
        return Ok(html! {
            p class="opaque-entry" {
                @if let Some(signature) = &signature {
                    (size(signature.received_bytes)) " signature bytes, no text delivered"
                    @if let Some(label) = &signature.label { " · label " code { (label) } }
                } @else { "Signed thinking block without text" }
                (opaque_why(&entry.context_entry_id, claude_code))
            }
        });
    }
    Ok(match preview(store, &entry.kind, &entry.content_hash)? {
        Some(Preview::Text(text))
            if matches!(entry.kind.as_str(), "Thinking" | "InlineThinking") =>
        {
            html! { details { summary { "Show " (entry.kind) } (render_text(&entry.kind, &text)) } }
        }
        Some(Preview::Text(text)) => render_text(&entry.kind, &text),
        Some(Preview::Mixed { content, .. }) => render_mixed(&content, &entry.target_step_id),
        None => html! { p class="empty" { "No text content." } },
    })
}

fn size(bytes: usize) -> String {
    tokens(i64::try_from(bytes).ok())
}

pub(super) fn signature(store: &BrowserStore<'_>, hash: &str) -> Result<Option<Signature>> {
    let block = store.text_content(hash, MAX_DISPLAYED)?;
    Ok(block.as_deref().and_then(Signature::of_block))
}

fn opaque_summary(store: &BrowserStore<'_>, hashes: &[String], noun: &str) -> Result<Markup> {
    let mut bytes = Some(0);
    for hash in hashes {
        // One unreadable signature makes the total unknown.
        let signature = signature(store, hash)?;
        bytes = bytes
            .zip(signature)
            .map(|(bytes, signature)| bytes + signature.received_bytes);
    }
    Ok(html! {
        p class="opaque-summary" {
            (hashes.len()) " opaque thinking " (noun) " · "
            (bytes.map_or("—".to_owned(), size))
            " signature bytes received without displayable text"
        }
    })
}

/// What the signature tells, in place of the text that did not arrive.
pub(super) fn opaque_facts(
    step: &StepRow,
    signature: Option<&Signature>,
    claude_code: bool,
) -> Markup {
    html! {
        p class="opaque-note" {
            "The provider delivered this thinking block as a signature without text, so there is no reasoning text to display."
            (opaque_why(&step.step_id, claude_code))
        }
        dl class="facts opaque-facts" {
            @if let Some(signature) = signature {
                (fact("Signature bytes received", size(signature.received_bytes)))
                (fact("Opaque payload bytes", signature.opaque_bytes.map_or("not decodable".to_owned(), size)))
                @if let Some(label) = &signature.label { (fact("Signature label", label)) }
                @if let Some(prefix) = &signature.prefix { (fact("Relay prefix", prefix)) }
                @if let Some(relay) = &signature.relay { (fact("Relay endpoint", relay)) }
            } @else { (fact("Signature", "not readable")) }
            @if step.reasoning_tokens.is_some() {
                (fact("Response reasoning tokens", tokens(step.reasoning_tokens)))
            }
        }
    }
}

fn opaque_card(store: &BrowserStore<'_>, step: &StepRow, claude_code: bool) -> Result<Markup> {
    let content = match &step.content_hash {
        Some(hash) => store.text_content(hash, MAX_DISPLAYED)?,
        None => None,
    };
    let signature = content.as_deref().and_then(Signature::of_block);
    Ok(html! {
        (step_head(step, "Open step"))
        div class="step-preview" data-preview {
            (opaque_facts(step, signature.as_ref(), claude_code))
            @if let Some(content) = &content {
                details class="provider-step" {
                    summary { "Show signed block" }
                    (render_text(OPAQUE_THINKING, content))
                }
            }
        }
    })
}

/// Why a thinking block has no text and how to get summaries. A button takes
/// the keyboard focus, and the style sheet shows the explanation beside it.
fn opaque_why(id: &str, claude_code: bool) -> Markup {
    let tip = format!("why-{id}");
    html! {
        span class="why" {
            button type="button" class="why-control" aria-describedby=(tip) { "Why?" }
            span role="tooltip" id=(tip) class="why-tip" {
                span class="why-line" {
                    "This usually means that the request asked for thinking display " code { "updates" } " or " code { "omitted" }
                    ". Both deliver a thinking block as a signature with an empty text field, so no readable reasoning arrives."
                }
                @if claude_code {
                    span class="why-line" {
                        "This session comes from Claude Code. Set " code { "\"showThinkingSummaries\": true" }
                        " in " code { "~/.claude/settings.json" } " and start a new session: its requests then ask for "
                        code { "thinking.display: \"summarized\"" } " and the summaries arrive as ordinary Thinking steps."
                    }
                    span class="why-line" {
                        code { "\"alwaysThinkingEnabled\": true" }
                        " only keeps thinking switched on for models that do not always think; on its own it does not bring the text back."
                    }
                } @else {
                    span class="why-line" {
                        "A client gets readable thinking by asking for " code { "thinking.display: \"summarized\"" }
                        " in the request; the summaries then arrive as ordinary Thinking steps."
                    }
                }
                span class="why-line" {
                    "A summary is a rewritten account of the reasoning rather than the reasoning itself, and no display setting returns the raw reasoning. Blocks replayed from earlier turns stay opaque whatever the new request asks for."
                }
            }
        }
    }
}
