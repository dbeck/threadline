mod search;
mod step;
mod turn;

pub use search::search;
pub use step::{blob, section, step};
pub use turn::{full_step_content, turn};

use std::path::Path;

use anyhow::Result;
use maud::{DOCTYPE, Markup, html};
use threadline_store::SCHEMA_VERSION;
use threadline_store::browser::{BrowserStore, SessionRow, SessionSummary, TurnSummary};
use threadline_store::{ModelResponseCount, UsageTotals};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use crate::turn::shorten_attachments;

const PAGE: usize = 50;
/// Longer content is not read into a page.
pub const MAX_DISPLAYED: i64 = 32 * 1024 * 1024;

fn layout(root: &Path, title: &str, content: Markup) -> Markup {
    html! {
        (DOCTYPE)
        html lang="en" {
            head {
                meta charset="utf-8";
                meta name="viewport" content="width=device-width,initial-scale=1";
                meta name="color-scheme" content="light dark";
                title { (title) " · Threadline" }
                link rel="stylesheet" href="/assets/browser.css";
                script src="/assets/browser.js" defer {}
            }
            body {
                a class="skip" href="#main" { "Skip to content" }
                header class="top" {
                    nav aria-label="Store navigation" {
                        a class="brand" href="/" { "Threadline" }
                        a href="/sessions" { "Sessions" }
                        a href="/search" { "Search" }
                    }
                    form class="find" action="/search" method="get" role="search" {
                        label class="sr-only" for="header-query" { "Find captured content or an identifier" }
                        input id="header-query" name="q" type="search" placeholder="Find text, ID, reference, hash";
                        button type="submit" { "Find" }
                    }
                }
                div class="storeline" {
                    span { "Read-only capture" }
                    code { (root.display()) }
                    button type="button" id="theme" aria-label="Change color theme" { "Theme" }
                }
                main id="main" tabindex="-1" { (content) }
                footer { "Observed evidence and recalled references · no capture writes" }
                div id="toast" class="toast" role="status" aria-live="polite" {}
            }
        }
    }
}

pub fn error(root: &Path, title: &str, message: &str) -> Markup {
    let content = html! {
        section class="error" role="alert" {
            h1 { (title) }
            p { (message) }
            p { a href="/" { "Return to overview" } }
        }
    };
    layout(root, title, content)
}

pub fn overview(store: &BrowserStore<'_>) -> Result<Markup> {
    let stats = store.stats()?;
    let sessions = store.sessions(None, 6)?;
    let content = html! {
        div class="hero" {
            p class="eyebrow" { "Captured-data browser" }
            h1 { "Store overview" }
            p { "Browse the model, inspect original evidence, and follow work from question to result." }
        }
        section aria-labelledby="counts-title" {
            h2 id="counts-title" { "Capture" }
            dl class="metrics" {
                (fact("Stored sessions", stats.sessions))
                (fact("Turns", stats.counts.turns))
                (fact("Steps", stats.counts.steps))
                (fact("Sections", stats.sections))
                (fact("Context references", stats.context_entries))
                (fact("Events", stats.events))
                (fact("Blobs", stats.blobs))
            }
            p class="muted" {
                (stats.blob_bytes) " content bytes · schema " (SCHEMA_VERSION)
                @if let Some(ts) = stats.last_event_ts_us { " · last event " (timestamp(ts)) }
            }
        }
        (usage(&stats.usage))
        (model_responses(&stats.usage.models))
        section aria-labelledby="recent-title" {
            div class="section-head" {
                h2 id="recent-title" { "Recent sessions" }
                a href="/sessions" { "All sessions" }
            }
            (session_table(store, &sessions))
        }
    };
    Ok(layout(store.root(), "Overview", content))
}

pub fn sessions(store: &BrowserStore<'_>, after: Option<&str>) -> Result<Markup> {
    let mut sessions = store.sessions(after.and_then(cursor), PAGE as i64 + 1)?;
    let next = (sessions.len() > PAGE).then(|| {
        let last = &sessions[PAGE - 1].session;
        format!(
            "/sessions?after={}%7C{}",
            last.started_ts_us, last.session_id
        )
    });
    sessions.truncate(PAGE);
    let content = html! {
        (breadcrumbs(&[("Overview", Some("/")), ("Sessions", None)]))
        h1 { "Sessions" }
        p class="muted" { "Newest first. Threadline identity and harness identity remain separate." }
        (session_table(store, &sessions))
        (next_link(next, "Older sessions"))
    };
    Ok(layout(store.root(), "Sessions", content))
}

pub fn session(
    store: &BrowserStore<'_>,
    session: &SessionRow,
    after: Option<&str>,
    kind: &str,
    status: &str,
) -> Result<Markup> {
    let main = store.canonical_main(session)?;
    let members = store.group_members(session, main.as_ref())?;
    let totals = store.usage(&members)?;
    let shows_group = main
        .as_ref()
        .is_some_and(|main| main.session_id == session.session_id);
    let limit = PAGE as i64 + 1;
    let mut turns = if shows_group {
        store.group_turns(&members, after.and_then(cursor), kind, status, limit)?
    } else {
        let after = after.and_then(|seq| seq.parse().ok());
        store.turns(&session.session_id, after, kind, status, limit)?
    };
    let next = (turns.len() > PAGE).then(|| {
        let last = &turns[PAGE - 1].turn;
        let after = if shows_group {
            format!("{}%7C{}", last.started_ts_us, last.turn_id)
        } else {
            last.seq.to_string()
        };
        format!(
            "/sessions/{}?after={after}&kind={kind}&status={status}",
            session.session_id
        )
    });
    turns.truncate(PAGE);
    let content = html! {
        (breadcrumbs(&[("Overview", Some("/")), ("Sessions", Some("/sessions")), ("Session", None)]))
        h1 { "Session " (short(&session.session_id)) }
        (identity("Threadline session", &session.session_id, None))
        @if let Some(id) = &session.harness_id { (identity("Harness session", id, None)) }
        @if let Some(group) = &session.group {
            (identity("Claude Code session", &group.session_id, None))
            @if let Some(device) = &group.device_id { (identity("Claude Code device", device, None)) }
            @if let Some(account) = &group.account_uuid { (identity("Claude Code account", account, None)) }
        }
        dl class="facts" {
            (fact("Started", timestamp(session.started_ts_us)))
            (fact("Last activity", timestamp(session.last_ts_us)))
            (fact("Cache retention", session.cache_retention.as_deref().unwrap_or("not stated")))
            @if let Some(group) = &session.group { (fact("Conversation role", &group.role)) }
        }
        @if let Some(main) = main.filter(|_| !shows_group) {
            p class="notice" {
                "This is a correlated " (role(session)) " conversation. Its main session is "
                a href={ "/sessions/" (main.session_id) } { "Session " (short(&main.session_id)) } "."
            }
        }
        @if members.len() > 1 {
            p class="muted" {
                "Usage and turns include " (members.len())
                " correlated sessions. Store session identities remain separate."
            }
        }
        (related_sessions(members.iter().filter(|member| member.session_id != session.session_id)))
        (usage(&totals))
        (model_responses(&totals.models))
        section aria-labelledby="turns-title" {
            h2 id="turns-title" { "Turns" }
            form class="filters" method="get" {
                (filter("Kind", "kind", kind, &[
                    ("work", "Work"), ("compaction", "Compaction"), ("side", "Side"), ("history", "History"),
                ]))
                (filter("Status", "status", status, &[
                    ("active", "Active"), ("completed", "Completed"), ("terminated", "Terminated"),
                ]))
                button type="submit" { "Apply filters" }
            }
            @if turns.is_empty() { p class="empty" { "No turns match these filters." } }
            ol class="rows" {
                @for turn in &turns {
                    @let origin = members.iter().find(|member| {
                        member.session_id == turn.turn.session_id && member.session_id != session.session_id
                    });
                    (turn_row(store, turn, origin))
                }
            }
            (next_link(next, "Later turns"))
        }
    };
    Ok(layout(store.root(), "Session", content))
}

fn session_table(store: &BrowserStore<'_>, sessions: &[SessionSummary]) -> Markup {
    html! {
        @if sessions.is_empty() { p class="empty" { "No sessions captured." } } @else {
            ol class="rows" {
                @for summary in sessions { (session_item(store, summary)) }
            }
        }
    }
}

fn session_item(store: &BrowserStore<'_>, summary: &SessionSummary) -> Markup {
    let id = &summary.session.session_id;
    let models = named_models(&summary.usage.models);
    let subagents = summary
        .related
        .iter()
        .filter(|session| role(session) == "subagent")
        .count();
    html! {
        li class="row-card" {
            a class="row-title" href={ "/sessions/" (id) } { "Session " (short(id)) }
            @if !models.is_empty() {
                div class="badges" { @for (name, responses) in models { (model_badge(name, responses)) } }
            }
            @for (label, hash) in [
                ("First user message", &summary.first_user_message),
                ("Last user message", &summary.last_user_message),
            ] {
                @if let Some(message) = message_title(store, hash.as_deref()) {
                    p class="session-opening" { span { (label) } (message) }
                }
            }
            div class="muted" {
                (summary.turns) " turns · "
                @if subagents > 0 {
                    (subagents) @if subagents == 1 { " subagent · " } @else { " subagents · " }
                }
                (timestamp(summary.session.last_ts_us))
            }
            div class="muted usage-summary" { (compact_usage(&summary.usage)) }
            (related_sessions(summary.related.iter()))
            @if let Some(id) = &summary.session.harness_id { div class="muted" { "Harness " (id) } }
        }
    }
}

fn related_sessions<'a>(related: impl Iterator<Item = &'a SessionRow>) -> Markup {
    let mut related = related.peekable();
    html! {
        @if related.peek().is_some() {
            div class="related-sessions muted" {
                "Related sessions: "
                @for (index, session) in related.enumerate() {
                    @if index > 0 { " · " }
                    a href={ "/sessions/" (session.session_id) } title=(role(session)) {
                        (role(session)) " " (short(&session.session_id))
                    }
                }
            }
        }
    }
}

/// `origin` is the session of the turn if it differs from the shown one.
fn turn_row(
    store: &BrowserStore<'_>,
    summary: &TurnSummary,
    origin: Option<&SessionRow>,
) -> Markup {
    let turn = &summary.turn;
    html! {
        li class="row-card" {
            a class="row-title" href={ "/turns/" (turn.turn_id) } {
                @if let Some(message) = message_title(store, summary.opening_message.as_deref()) {
                    (message)
                } @else {
                    (turn.kind) " turn " (turn.seq)
                }
            }
            div class="badges" {
                (kind_badge(&turn.kind)) (badge(&turn.status))
                @if let Some(reason) = &turn.end_reason { (badge(reason)) }
                @if let Some(origin) = origin { (origin_badge(origin)) }
            }
            div class="muted" {
                "Turn " (turn.seq) " · " (turn.kind) " · " (summary.steps) " steps · "
                (summary.context_entries) " context references"
            }
            div class="muted usage-summary" { (compact_usage(&summary.usage)) }
            div class="muted" { (timestamp(turn.started_ts_us)) }
        }
    }
}

fn origin_badge(origin: &SessionRow) -> Markup {
    let (label, description) = if role(origin) == "subagent" {
        ("Subagent", "Claude Code subagent or helper session")
    } else {
        ("Related main", "Related main session")
    };
    html! {
        a class="badge" href={ "/sessions/" (origin.session_id) } title={ (description) " " (origin.session_id) } {
            (label)
        }
    }
}

fn role(session: &SessionRow) -> &str {
    session
        .group
        .as_ref()
        .map_or("main", |group| group.role.as_str())
}

/// A row shows no message if its content is damaged, missing or too long.
fn message_title(store: &BrowserStore<'_>, hash: Option<&str>) -> Option<String> {
    let text = store.text_content(hash?, MAX_DISPLAYED).ok()??;
    Some(summarize(&shorten_attachments(&text).unwrap_or(text), 240))
}

fn summarize(text: &str, limit: usize) -> String {
    let words = text.split_whitespace().enumerate();
    let mut characters = words.flat_map(|(index, word)| {
        let space = (index > 0).then_some(' ');
        space.into_iter().chain(word.chars())
    });
    let mut summary: String = characters.by_ref().take(limit).collect();
    if characters.next().is_some() {
        summary.push('…');
    }
    summary
}

fn usage(totals: &UsageTotals) -> Markup {
    let reported = totals.responses - totals.responses_without_usage;
    let share = cached_share(totals).map_or("—".to_owned(), |share| format!("{share:.1}%"));
    let uncached = match (totals.prompt_tokens, totals.cached_tokens) {
        (Some(prompt), Some(cached)) if totals.responses_without_cached_share == 0 => {
            Some(prompt.saturating_sub(cached))
        }
        _ => None,
    };
    html! {
        section class="usage" aria-labelledby="usage-title" {
            h2 id="usage-title" { "Tokens and cache" }
            @if reported == 0 {
                p class="empty" { "No provider usage reported." }
            } @else {
                dl class="metrics small" {
                    (fact("Input", tokens(totals.prompt_tokens)))
                    (fact("Cached input (read)", format!("{} ({share})", tokens(totals.cached_tokens))))
                    @if totals.cache_write_tokens.is_some_and(|count| count > 0) {
                        (fact("Cache write", tokens(totals.cache_write_tokens)))
                    }
                    (fact("Uncached input", tokens(uncached)))
                    (fact("Output", tokens(totals.completion_tokens)))
                    (fact("Total", tokens(totals.total_tokens)))
                }
                p class="muted" {
                    "Token-weighted across " (reported) " provider "
                    @if reported == 1 { "response" } @else { "responses" } "."
                }
                @if totals.reasoning_tokens.is_some_and(|count| count > 0) {
                    p class="muted" {
                        (tokens(totals.reasoning_tokens))
                        " reasoning tokens included in output, not added again."
                    }
                }
            }
        }
    }
}

fn compact_usage(totals: &UsageTotals) -> String {
    if totals.responses == totals.responses_without_usage {
        return "No provider usage reported".to_owned();
    }
    let total = tokens(totals.total_tokens);
    match cached_share(totals) {
        Some(share) => format!("{total} tokens · {share:.1}% input cached"),
        None => format!("{total} tokens · input cached —"),
    }
}

/// The percentage of cached input, if every response makes it known.
fn cached_share(totals: &UsageTotals) -> Option<f64> {
    let prompt = totals.prompt_tokens.filter(|count| *count > 0)?;
    let cached = totals.cached_tokens?;
    (totals.responses_without_cached_share == 0).then(|| cached as f64 * 100.0 / prompt as f64)
}

/// A count with separated thousands, or a dash if none was reported.
fn tokens(count: Option<i64>) -> String {
    let Some(count) = count else {
        return "—".to_owned();
    };
    let digits = count.unsigned_abs().to_string();
    let mut formatted = String::from(if count < 0 { "-" } else { "" });
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index).is_multiple_of(3) {
            formatted.push(',');
        }
        formatted.push(digit);
    }
    formatted
}

fn model_responses(models: &[ModelResponseCount]) -> Markup {
    let models = named_models(models);
    html! {
        section class="usage" aria-labelledby="models-title" {
            h2 id="models-title" { "Models" }
            @if models.is_empty() {
                p class="empty" { "No responses with a served-model identity captured." }
            } @else {
                p class="muted" { "Distinct provider responses, grouped by served model." }
                dl class="metrics small" {
                    @for (name, responses) in models {
                        (fact(name, format!("{responses} {}", if responses == 1 { "response" } else { "responses" })))
                    }
                }
            }
        }
    }
}

fn named_models(models: &[ModelResponseCount]) -> Vec<(&str, i64)> {
    models
        .iter()
        .filter_map(|model| Some((model.served_model.as_deref()?, model.responses)))
        .collect()
}

fn model_badge(name: &str, responses: i64) -> Markup {
    let plural = if responses == 1 { "" } else { "s" };
    html! {
        span class="badge model-badge" title={ (responses) " provider response" (plural) } {
            (name) " × " (responses)
        }
    }
}

fn kind_badge(kind: &str) -> Markup {
    let (icon, description) = match kind {
        "work" => ("●", "Work: a turn opened by a live user message"),
        "history" => (
            "↶",
            "History: reconstructed earlier steps, not a live work turn",
        ),
        "compaction" => (
            "▤",
            "Compaction: harness-generated conversation summary work",
        ),
        "side" => (
            "↯",
            "Side: a harness prompt suggestion or recap that branches off the conversation",
        ),
        _ => ("○", "Other turn kind"),
    };
    html! {
        span class={ "badge kind-badge kind-" (kind) } title=(description) aria-label=(description) {
            span aria-hidden="true" { (icon) } " " (kind)
        }
    }
}

fn badge(value: &str) -> Markup {
    html! { span class="badge" { (value) } }
}

fn identity(label: &str, value: &str, url: Option<&str>) -> Markup {
    html! {
        div class="identity" {
            span class="identity-label" { (label) }
            @if let Some(url) = url { a href=(url) { code { (value) } } } @else { code { (value) } }
            button type="button" class="copy" data-copy=(value) aria-label={ "Copy " (label) } { "Copy" }
        }
    }
}

fn breadcrumbs(items: &[(&str, Option<&str>)]) -> Markup {
    html! {
        nav class="breadcrumbs" aria-label="Breadcrumb" {
            ol {
                @for (label, url) in items {
                    li {
                        @if let Some(url) = url { a href=(url) { (label) } }
                        @else { span aria-current="page" { (label) } }
                    }
                }
            }
        }
    }
}

fn fact(label: &str, value: impl std::fmt::Display) -> Markup {
    html! { div { dt { (label) } dd { (value) } } }
}

fn filter(label: &str, name: &str, selected: &str, choices: &[(&str, &str)]) -> Markup {
    html! {
        label {
            (label)
            select name=(name) {
                option value="" selected[selected.is_empty()] { "All" }
                @for (value, label) in choices {
                    option value=(value) selected[*value == selected] { (label) }
                }
            }
        }
    }
}

fn next_link(url: Option<String>, label: &str) -> Markup {
    html! {
        @if let Some(url) = url {
            nav class="pagination" { a rel="next" href=(url) { (label) " →" } }
        }
    }
}

fn cursor(text: &str) -> Option<(i64, &str)> {
    let (ts, id) = text.split_once('|')?;
    Some((ts.parse().ok()?, id))
}

fn timestamp(ts_us: i64) -> String {
    OffsetDateTime::from_unix_timestamp(ts_us.div_euclid(1_000_000))
        .ok()
        .and_then(|time| time.format(&Rfc3339).ok())
        .unwrap_or_else(|| ts_us.to_string())
}

fn short(id: &str) -> String {
    id.chars().take(8).collect()
}
