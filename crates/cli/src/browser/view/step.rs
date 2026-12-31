use std::fmt::Write;

use threadline_store::browser::StepRow;

use super::super::content::{
    can_hold_images, parse_mixed_content, render_markdown, render_mixed, starts_with_parts,
};
use super::turn::{
    OPAQUE_THINKING, is_claude_code, opaque_facts, render_text, signature, step_badges, verbatim,
};
use super::*;

const WINDOW: usize = 128 * 1024;
const CONTEXT_PAGE: usize = 100;

pub fn step(
    store: &BrowserStore<'_>,
    id: &str,
    offset: usize,
    after: Option<i64>,
) -> Result<Markup> {
    let step = store.step(id)?;
    let sections = store.sections(id)?;
    let session = format!("/sessions/{}", step.session_id);
    let turn = step.turn_id.as_ref().map(|id| format!("/turns/{id}"));
    let hash = step.content_hash.as_deref();
    let opaque = match hash {
        Some(hash) if step.kind == OPAQUE_THINKING => {
            let claude_code = is_claude_code(store, &step.session_id)?;
            // The content below also shows a damaged block.
            let signature = signature(store, hash).ok().flatten();
            Some(opaque_facts(&step, signature.as_ref(), claude_code))
        }
        _ => None,
    };
    let content = html! {
        (breadcrumbs(&[
            ("Overview", Some("/")), ("Session", Some(&session)), ("Turn", turn.as_deref()),
            ("Step", None),
        ]))
        (step_badges(&step))
        h1 { (step.kind) " step" }
        (identity("Step", id, None))
        @if let (Some(reference), Some(hash)) = (store.step_reference(&step)?, hash) {
            (identity("Reference", &reference, Some(&format!("/blobs/{hash}"))))
        }
        (identity("Exchange", &store.exchange_id(id)?, None))
        (metadata(&step))
        @if let Some(facts) = opaque { (facts) }
        @if let Some(hash) = hash {
            (stored_content(store, hash, offset, &format!("/steps/{id}"), Display::Step { kind: &step.kind, id })?)
        }
        @if !sections.is_empty() {
            section aria-labelledby="sections-title" {
                h2 id="sections-title" { "Sections" }
                ol class="rows" {
                    @for section in &sections {
                        li class="row-card" {
                            a class="row-title" href={ "/sections/" (section.section_id) } {
                                (section.position) " · " (section.kind)
                            }
                            @if let Some(hash) = &section.content_hash { div class="muted" { (hash) } }
                        }
                    }
                }
            }
        }
        @if step.kind == "UserContext" { (context_references(store, id, after)?) }
    };
    Ok(layout(store.root(), "Step", content))
}

pub fn section(store: &BrowserStore<'_>, id: &str, offset: usize) -> Result<Markup> {
    let section = store.section(id)?;
    let step = format!("/steps/{}", section.step_id);
    let display = match section.kind.as_str() {
        "Summary" => Display::Markdown,
        _ => Display::Stored,
    };
    let content = html! {
        (breadcrumbs(&[("Overview", Some("/")), ("Step", Some(&step)), ("Section", None)]))
        h1 { (section.kind) " section" }
        (identity("Section", id, None))
        dl class="facts" {
            (fact("Position", section.position))
            (fact("Bytes", tokens(section.bytes)))
        }
        p { a href=(step) { "Parent step" } }
        @if let Some(hash) = &section.content_hash {
            (stored_content(store, hash, offset, &format!("/sections/{id}"), display)?)
        }
    };
    Ok(layout(store.root(), "Section", content))
}

pub fn blob(store: &BrowserStore<'_>, hash: &str, offset: usize) -> Result<Markup> {
    let content = html! {
        (breadcrumbs(&[("Overview", Some("/")), ("Blob", None)]))
        h1 { "Content blob" }
        (stored_content(store, hash, offset, &format!("/blobs/{hash}"), Display::Stored)?)
    };
    Ok(layout(store.root(), "Blob", content))
}

/// How content is shown.
enum Display<'a> {
    Stored,
    Markdown,
    Step { kind: &'a str, id: &'a str },
}

/// Stored content in windows, or whole if a step needs all of it for display.
fn stored_content(
    store: &BrowserStore<'_>,
    hash: &str,
    offset: usize,
    base: &str,
    display: Display<'_>,
) -> Result<Markup> {
    let window = store.window(hash, offset, WINDOW)?;
    let whole = match display {
        Display::Step { kind, id } if window.verified && offset == 0 => {
            whole_content(store, hash, kind, id, window.text.as_deref())?
        }
        _ => None,
    };
    let end = window.offset + window.data.len();
    Ok(html! {
        section class="content" aria-labelledby="content-title" {
            div class="section-head" {
                h2 id="content-title" { "Content" }
                a class="button secondary" href={ "/blobs/" (hash) "/download" } { "Download original" }
            }
            (identity("SHA-256", hash, Some(&format!("/blobs/{hash}"))))
            p class="muted" {
                @if whole.is_none() { "Bytes " (window.offset) "–" (end) " of " }
                (window.total) @if whole.is_some() { " bytes" } " · "
                @if window.verified { "hash verified" }
                @else { strong class="error-text" { "hash mismatch" } }
            }
            @if let Some(whole) = whole { (whole) } @else {
                @if let Some(text) = &window.text {
                    @match display {
                        Display::Markdown => (render_markdown(text)),
                        Display::Step { kind: kind @ ("UserMessage" | "Thinking" | "InlineThinking" | "Prose"), .. } => (render_text(kind, text)),
                        _ => (verbatim(text)),
                    }
                } @else {
                    p class="notice" { "Binary content, shown as hexadecimal." }
                    pre class="text hex" tabindex="0" { (hex(window.offset, &window.data)) }
                }
                @if window.previous.is_some() || window.next.is_some() {
                    nav class="pagination" aria-label="Content windows" {
                        @if let Some(previous) = window.previous {
                            a href={ (base) "?offset=" (previous) } { "← Previous window" }
                        }
                        @if let Some(next) = window.next {
                            a href={ (base) "?offset=" (next) } { "Next window →" }
                        }
                    }
                }
            }
        }
    })
}

/// A compaction summary or a message with images, which a window could cut.
fn whole_content(
    store: &BrowserStore<'_>,
    hash: &str,
    kind: &str,
    step_id: &str,
    start: Option<&str>,
) -> Result<Option<Markup>> {
    let summary = kind == "CompactionSummary";
    let parts = can_hold_images(kind) && start.is_some_and(starts_with_parts);
    if start.is_none() || !(summary || parts) {
        return Ok(None);
    }
    let Some(text) = store.text_content(hash, MAX_DISPLAYED)? else {
        return Ok(None);
    };
    if summary {
        return Ok(Some(html! {
            (render_text(kind, &text))
            details class="provider-step" {
                summary { "Original Markdown and XML" }
                (verbatim(&text))
            }
        }));
    }
    let Some(mut content) = parse_mixed_content(&text) else {
        return Ok(None);
    };
    let cut = content.shorten(WINDOW);
    Ok(Some(html! {
        (render_mixed(&content, step_id))
        @if cut {
            p class="notice" {
                "The text is cut. " a href={ "/blobs/" (hash) } { "Open the stored content" } " to read all of it."
            }
        }
    }))
}

fn hex(offset: usize, bytes: &[u8]) -> String {
    let mut lines = String::new();
    for (index, line) in bytes.chunks(16).enumerate() {
        let _ = write!(lines, "{:08x} ", offset + index * 16);
        for byte in line {
            let _ = write!(lines, " {byte:02x}");
        }
        lines.push('\n');
    }
    lines
}

fn metadata(step: &StepRow) -> Markup {
    let counts = [
        ("Prompt tokens", step.prompt_tokens),
        ("Cached tokens", step.cached_tokens),
        ("Completion tokens", step.completion_tokens),
        ("Reasoning tokens", step.reasoning_tokens),
        ("Total tokens", step.total_tokens),
    ];
    let cache_writes = [
        ("Cache write tokens", step.cache_write_tokens),
        ("Cache write 5m tokens", step.cache_write_5m_tokens),
        ("Cache write 1h tokens", step.cache_write_1h_tokens),
    ];
    let numbers = [
        ("Request position", step.position),
        ("Provider index", step.provider_index),
        ("Response created", step.response_created),
        ("Retry count", step.retry_count),
    ];
    let names = [
        ("Parent step ID", &step.parent_id),
        ("Provider call ID", &step.provider_id),
        ("Provider block type", &step.provider_type),
        ("Harness call ID", &step.call_id),
        ("Finish reason", &step.finish_reason),
        ("Response ID", &step.response_id),
        ("Served model", &step.served_model),
        ("Requested model", &step.requested_model),
        ("User agent", &step.user_agent),
        ("SDK fingerprint", &step.sdk_fingerprint),
        ("Provider request ID", &step.provider_request_id),
        ("Load balancer request ID", &step.lb_request_id),
        ("Provider receive time", &step.provider_receive_time),
    ];
    html! {
        dl class="facts metadata" {
            @if let Some(seq) = step.seq { (fact("Sequence", seq)) }
            (fact("Timestamp", timestamp(step.ts_us)))
            (fact("Bytes", tokens(step.bytes)))
            @for (label, value) in numbers { @if let Some(value) = value { (fact(label, value)) } }
            @for (label, value) in names { @if let Some(value) = value { (fact(label, value)) } }
            @if step.direction == "response" {
                @for (label, count) in counts { (fact(label, tokens(count))) }
                @for (label, count) in cache_writes {
                    @if count.is_some() { (fact(label, tokens(count))) }
                }
            }
        }
    }
}

fn context_references(store: &BrowserStore<'_>, id: &str, after: Option<i64>) -> Result<Markup> {
    let mut entries = store.context_entries(id, after, CONTEXT_PAGE as i64 + 1)?;
    let next = (entries.len() > CONTEXT_PAGE)
        .then(|| format!("/steps/{id}?after={}", entries[CONTEXT_PAGE - 1].position));
    entries.truncate(CONTEXT_PAGE);
    Ok(html! {
        section aria-labelledby="context-title" {
            h2 id="context-title" { "Context references" }
            p class="muted" { "Recalled references point to original steps; they are not new executions." }
            ol class="rows" {
                @for entry in &entries {
                    li class="row-card" {
                        span class="seq" { (entry.position) }
                        " " (entry.kind) " · " (entry.provenance) " · "
                        a href={ "/steps/" (entry.target_step_id) } { (entry.target_step_id) }
                        (identity("Reference", &entry.content_reference, Some(&format!("/blobs/{}", entry.content_hash))))
                    }
                }
            }
            (next_link(next, "Next references"))
        }
    })
}
