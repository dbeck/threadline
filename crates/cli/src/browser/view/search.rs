use threadline_store::browser::{
    DirectMatch, DirectMatches, DirectTarget, ReferenceTarget, SearchCursor, SearchMatch,
};
use urlencoding::encode;

use super::turn::STEP_KINDS;
use super::*;

const SECTION_KINDS: [&str; 5] = [
    "SystemPrompt",
    "ToolDefinitions",
    "Conversation",
    "Summary",
    "ProviderContext",
];

pub fn search(
    store: &BrowserStore<'_>,
    text: &str,
    session: &str,
    kind: &str,
    direction: &str,
    after: Option<&str>,
) -> Result<Markup> {
    let after = after.and_then(SearchCursor::parse);
    let mut direct = DirectMatches::default();
    let mut results = None;
    if !text.is_empty() {
        // A search that continues stays a text search.
        if after.is_none() {
            direct = store.direct_matches(text)?;
        }
        if direct.matches.is_empty() {
            results = Some(store.search(text, session, kind, direction, after.as_ref())?);
        }
    }
    let kinds: Vec<_> = STEP_KINDS
        .iter()
        .chain(&SECTION_KINDS)
        .map(|kind| (*kind, *kind))
        .collect();
    let by_start_of_id = direct.matches.iter().any(|found| {
        !matches!(
            found.target,
            DirectTarget::ExchangeId | DirectTarget::ProviderId
        )
    });
    let content = html! {
        (breadcrumbs(&[("Overview", Some("/")), ("Search", None)]))
        h1 { "Search and direct lookup" }
        form class="search-panel" method="get" {
            label for="query" { "Literal text, identifier, reference, exchange or provider ID, or content hash" }
            input id="query" name="q" type="search" value=(text) required;
            div class="filters" {
                label { "Session UUID (optional)" input name="session" value=(session); }
                (filter("Kind", "kind", kind, &kinds))
                (filter("Direction", "direction", direction, &[("request", "Request"), ("response", "Response")]))
            }
            button type="submit" { "Search" }
        }
        p class="notice" { "Case-sensitive literal search in steps and sections, newest first." }
        @if !direct.matches.is_empty() {
            section aria-labelledby="direct-title" {
                h2 id="direct-title" { "Direct matches" }
                ul class="rows" { @for found in &direct.matches { (direct_match(found)) } }
                @if direct.more {
                    p class="notice" {
                        "There are more matches."
                        @if by_start_of_id { " Enter more of the ID to find a single one." }
                    }
                }
            }
        }
        @if let Some((matches, next)) = &results {
            section aria-labelledby="results-title" {
                h2 id="results-title" { "Text results" }
                @if matches.is_empty() {
                    p class="empty" {
                        @if next.is_none() { "No matching content." }
                        @else { "No matches in this part of the search. Resume to continue." }
                    }
                }
                ol class="rows search-results" { @for found in matches { (text_match(found)) } }
                @if next.is_none() { p class="muted" { "Search complete." } }
                (next_link(next.as_ref().map(|after| {
                    format!(
                        "/search?q={}&session={}&kind={}&direction={}&after={}",
                        encode(text), encode(session), encode(kind), encode(direction), encode(&after.to_string())
                    )
                }), "Resume search"))
            }
        }
    };
    Ok(layout(store.root(), "Search", content))
}

fn direct_match(found: &DirectMatch) -> Markup {
    let (title, page) = match found.target {
        DirectTarget::Session => ("Session", "sessions"),
        DirectTarget::Turn => ("Turn", "turns"),
        DirectTarget::Step => ("Step", "steps"),
        DirectTarget::Section => ("Section", "sections"),
        DirectTarget::StepReference => ("Step reference", "steps"),
        DirectTarget::SectionReference => ("Section reference", "sections"),
        DirectTarget::ContentHash => ("Content hash", "blobs"),
        DirectTarget::ExchangeId => ("Step of the exchange", "steps"),
        DirectTarget::ProviderId => ("Provider attribute", "steps"),
    };
    html! {
        li class="row-card" {
            a href={ "/" (page) "/" (found.id) } { strong { (title) } } " " code { (found.id) }
        }
    }
}

fn text_match(found: &SearchMatch) -> Markup {
    let page = match found.target {
        ReferenceTarget::Step => "steps",
        ReferenceTarget::Section => "sections",
    };
    html! {
        li class="row-card" {
            a class="row-title" href={ "/" (page) "/" (found.id) } { (found.kind) }
            div class="badges" {
                (badge(&found.direction))
                @if found.provenance != "observed" { (badge(&found.provenance)) }
            }
            div class="muted" {
                code { (found.id) }
                @if let Some(turn) = &found.turn_id { " · turn " code { (turn) } }
            }
            @if let Some(ts_us) = found.ts_us { div class="muted" { (timestamp(ts_us)) } }
            p class="preview" { (found.excerpt) }
        }
    }
}
