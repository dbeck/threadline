#![cfg(unix)]

use serde_json::json;

#[allow(dead_code)]
mod common;
#[allow(dead_code)]
#[path = "common/browser.rs"]
mod fixture;
#[allow(dead_code)]
#[path = "common/proxy.rs"]
mod proxy;
use fixture::{Browser, Fixture, Recording, assert_shows, blob, follow, next_page, turn};

/// The pages that the matches link to.
fn links(page: &str) -> Vec<&str> {
    let (_, main) = page.split_once("<main").unwrap();
    main.split("<li class=\"row-card\">")
        .skip(1)
        .map(|row| {
            let (_, link) = row.split_once("href=\"").unwrap();
            link.split_once('"').unwrap().0
        })
        .collect()
}

fn direct(browser: &Browser, query: &str) -> Vec<String> {
    let page = browser.page(&format!("/search?q={query}"));
    assert!(page.contains("Direct matches"), "{query}: {page}");
    assert!(!page.contains("Text results"), "{query}: {page}");
    links(&page).iter().map(|link| link.to_string()).collect()
}

fn text(browser: &Browser, query: &str) -> Vec<String> {
    let page = browser.page(&format!("/search?q={query}"));
    assert!(!page.contains("Direct matches"), "{query}: {page}");
    assert!(page.contains("Search complete."), "{query}: {page}");
    links(&page).iter().map(|link| link.to_string()).collect()
}

fn section(fixture: &Fixture, id: &str, step: &str) {
    fixture
        .db
        .execute(
            "INSERT INTO section SELECT ?1, step_id, NULL, 0, 'SystemPrompt', content_hash, bytes
             FROM step WHERE step_id = ?2",
            [id, step],
        )
        .unwrap();
}

#[tokio::test]
async fn recorded_steps_and_sections_are_found() -> anyhow::Result<()> {
    let recording = Recording::start("openai", "/v1/chat/completions", false).await?;
    let messages = json!([
        {"role": "system", "content": "a PROMPT_WORD for the harness"},
        {"role": "user", "content": "the SHARED_WORD <b>question</b>"},
    ]);
    let answer = json!({"id": "resp-1", "model": "served", "choices": [
        {"message": {"content": "the SHARED_WORD answer"}, "finish_reason": "stop"}]});
    recording.send(&messages, &answer).await?;
    let recorded = recording.finish().await?;
    let browser = &recorded.browser;

    let question = format!("/steps/{}", recorded.step("UserMessage"));
    let answer = format!("/steps/{}", recorded.step("Prose"));
    let page = browser.page("/search?q=SHARED_WORD");
    let mut found = links(&page);
    found.sort();
    let mut expected = [question.as_str(), answer.as_str()];
    expected.sort();
    assert_eq!(found, expected);
    let turn = recorded.one("SELECT turn_id FROM turn WHERE kind = 'work'");
    assert_shows(
        &page,
        &[
            "<p class=\"preview\">the SHARED_WORD &lt;b&gt;question&lt;/b&gt;</p>",
            &format!("turn <code>{turn}</code>"),
            "value=\"SHARED_WORD\"",
        ],
    );
    assert_eq!(text(browser, "shared_word"), Vec::<String>::new());

    let session = recorded.one("SELECT session_id FROM session");
    for (filters, expected) in [
        ("kind=Prose", vec![answer.clone()]),
        ("direction=request", vec![question.clone()]),
        ("kind=Prose&direction=request", vec![]),
        (
            &format!("session={session}&kind=UserMessage"),
            vec![question],
        ),
        ("session=another", vec![]),
    ] {
        assert_eq!(text(browser, &format!("SHARED_WORD&{filters}")), expected);
    }

    // The command covers only steps.
    let section = recorded.one("SELECT section_id FROM section WHERE kind = 'SystemPrompt'");
    assert_eq!(
        text(browser, "PROMPT_WORD"),
        [format!("/sections/{section}")]
    );
    let output = common::cli(recorded.dir.path(), &["step", "search", "PROMPT_WORD"]);
    assert!(common::stdout(output).is_empty());

    assert_eq!(direct(browser, &turn), [format!("/turns/{turn}")]);
    assert_eq!(direct(browser, "resp-1"), [answer]);
    Ok(())
}

#[test]
fn identifiers_references_and_hashes_are_looked_up_directly() {
    let fixture = Fixture::new();
    fixture.session("session-aa", 1);
    fixture.turn("turn-aaaa", "session-aa", 1, "work", "completed", 1);
    for (seq, id) in ["step-aaaa-1", "step-aaaa-2", "step-aaaa-3"]
        .iter()
        .enumerate()
    {
        fixture.step(id, "turn-aaaa", seq as i64, "Prose", "response", id);
    }
    fixture.step("step_bbbb", "turn-aaaa", 9, "Prose", "response", "b");
    fixture.set("step-aaaa-1", "provider_id = 'call_1'");
    fixture.set("step-aaaa-2", "call_id = 'call_2', response_id = 'r'");
    section(&fixture, "section-aaaa", "step-aaaa-1");
    let (hash, path) = blob(&fixture, "step-aaaa-1");
    let browser = fixture.browse();
    fixture.set("step-aaaa-3", "exchange_id = 'x1'");
    fixture.set("step_bbbb", "exchange_id = 'x1'");
    for (query, expected) in [
        ("session-", vec!["/sessions/session-aa"]),
        ("turn-aaaa", vec!["/turns/turn-aaaa"]),
        // Only the first two of many are listed.
        ("step-aaa", vec!["/steps/step-aaaa-1", "/steps/step-aaaa-2"]),
        ("step-aaaa-3", vec!["/steps/step-aaaa-3"]),
        ("step_bbb", vec!["/steps/step_bbbb"]),
        ("section-", vec!["/sections/section-aaaa"]),
        ("x1", vec!["/steps/step-aaaa-3", "/steps/step_bbbb"]),
        ("call_1", vec!["/steps/step-aaaa-1"]),
        ("call_2", vec!["/steps/step-aaaa-2"]),
        ("r", vec!["/steps/step-aaaa-2"]),
        (&hash, vec![&*format!("/blobs/{hash}")]),
        (
            &format!("$Prose:step-aaaa-1:{hash}"),
            vec!["/steps/step-aaaa-1"],
        ),
        (
            &format!("$SystemPrompt:section-aaaa:{hash}"),
            vec!["/sections/section-aaaa"],
        ),
    ] {
        assert_eq!(direct(&browser, query), expected, "{query}");
    }
    // A short start of an ID and a reference to other content are only text.
    for query in [
        "session".to_owned(),
        format!("$Prose:step-aaaa-2:{hash}"),
        "0".repeat(64),
    ] {
        assert_eq!(text(&browser, &query), Vec::<String>::new());
    }
    std::fs::remove_file(path).unwrap();
    assert_eq!(direct(&browser, &hash), [format!("/blobs/{hash}")]);
}

#[test]
fn wildcards_are_ordinary_characters() {
    let fixture = turn();
    for (seq, (id, content)) in [
        ("underscores", "________"),
        ("percent", "%%%%%%%%"),
        ("backslashes", r"\\\\\\\\"),
        ("escaped", "a & b=\"c\" + é"),
    ]
    .iter()
    .enumerate()
    {
        fixture.step(id, "t", seq as i64, "Prose", "response", content);
    }
    let browser = fixture.browse();
    for (query, id) in [
        ("________", "underscores"),
        ("%25%25%25%25%25%25%25%25", "percent"),
        ("%5C%5C%5C%5C%5C%5C%5C%5C", "backslashes"),
        ("a+%26+b%3D%22c%22+%2B+%C3%A9", "escaped"),
    ] {
        assert_eq!(text(&browser, query), [format!("/steps/{id}")]);
    }
}

#[test]
fn pages_show_every_match_once() {
    let fixture = turn();
    let mut expected = Vec::new();
    for n in 0..120 {
        let id = format!("p{n:03}");
        fixture.step(&id, "t", n, "Prose", "response", &format!("needle & {n}"));
        expected.push(format!("/steps/{id}"));
        if n % 2 == 0 {
            section(&fixture, &format!("s{n:03}"), &id);
            expected.push(format!("/sections/s{n:03}"));
        }
    }
    // Most have equal times, and some have none.
    let db = &fixture.db;
    db.execute("UPDATE step SET ts_us = 5 WHERE seq < 100", [])
        .unwrap();
    db.execute("UPDATE step SET ts_us = NULL WHERE seq < 10", [])
        .unwrap();
    let browser = fixture.browse();
    let mut page = browser.page("/search?q=needle+%26&session=s&direction=response");
    let mut found = Vec::new();
    loop {
        found.extend(links(&page).iter().map(|link| link.to_string()));
        assert!(found.len() <= expected.len(), "a page is repeated");
        let Some(next) = next_page(&page) else {
            break;
        };
        assert!(links(&page).len() <= 50);
        assert!(!page.contains("Search complete."));
        page = follow(&browser, next);
    }
    assert!(page.contains("Search complete."));
    assert_eq!(found[0], "/steps/p119");
    found.sort();
    expected.sort();
    assert_eq!(found, expected);

    // A search that ends with a full page has no next page.
    db.execute("DELETE FROM section", []).unwrap();
    db.execute("DELETE FROM step WHERE seq >= 50", []).unwrap();
    assert_eq!(text(&browser, "needle").len(), 50);
}

#[test]
fn a_search_without_text_or_readable_content_is_explained() {
    let fixture = turn();
    fixture.step("m", "t", 1, "UserMessage", "request", "the question");
    let (hash, path) = blob(&fixture, "m");
    let browser = fixture.browse();
    for path in ["/search", "/search?q=", "/search?q=&kind=Prose&after=x"] {
        let page = browser.page(path);
        assert!(page.contains("<h1>Search and direct lookup</h1>"), "{page}");
        assert!(!page.contains("results"), "{page}");
    }
    assert!(browser.page("/").contains("action=\"/search\""));
    assert!(
        browser
            .page("/search?q=absent")
            .contains("No matching content.")
    );
    // An address that was changed by hand starts from the beginning.
    assert_eq!(text(&browser, "question&after=x"), ["/steps/m"]);

    let index = |path: &str| {
        let sql = "UPDATE blob SET path = ?1 WHERE hash = ?2";
        fixture.db.execute(sql, [path, &hash]).unwrap();
    };
    index("wrong");
    for query in ["question", &hash] {
        let (head, body) = browser.send("GET", &format!("/search?q={query}"), &browser.address);
        assert!(head.starts_with("http/1.1 500"), "{head}");
        let error = format!("blob {hash}: path mismatch in blob index");
        assert!(body.contains(&error), "{body}");
    }
    index(&format!("{}/{}/{hash}", &hash[..2], &hash[2..4]));

    for expected in ["hash mismatch for blob", "read blob"] {
        if expected == "read blob" {
            std::fs::remove_file(&path).unwrap();
        } else {
            std::fs::write(&path, "THE QUESTION").unwrap();
        }
        let (head, body) = browser.send("GET", "/search?q=question", &browser.address);
        assert!(head.starts_with("http/1.1 500"), "{head}");
        assert!(body.contains(expected) && body.contains(&hash), "{body}");
    }
}

#[test]
fn a_resumed_search_stays_a_text_search() {
    let fixture = turn();
    for n in 0..56 {
        let id = format!("p{n:03}");
        fixture.step(&id, "t", n, "Prose", "response", &format!("call_1 {n}"));
    }
    let browser = fixture.browse();
    let page = browser.page("/search?q=call_1&session=s&kind=Prose");
    let next = next_page(&page).unwrap();
    fixture.step("new", "t", 99, "ToolCall", "response", "call_1");
    fixture.set("new", "provider_id = 'call_1'");
    let expected: Vec<_> = (0..6).rev().map(|n| format!("/steps/p{n:03}")).collect();
    let rest = follow(&browser, next);
    assert!(rest.contains("Text results"), "{rest}");
    assert_eq!(links(&rest), expected);
    assert_eq!(direct(&browser, "call_1"), ["/steps/new"]);
    // Without a valid position, the search is a new one.
    assert_eq!(
        direct(&browser, "call_1&after=5%7Cturn%7Cp1"),
        ["/steps/new"]
    );
}

#[test]
fn section_kinds_can_be_selected() {
    let fixture = turn();
    for n in 0..60 {
        let id = format!("p{n:03}");
        fixture.step(&id, "t", n, "Prose", "response", "needle");
        section(&fixture, &format!("s{n:03}"), &id);
    }
    let browser = fixture.browse();
    let mut page = browser.page("/search?q=needle&kind=SystemPrompt");
    let mut found = 0;
    loop {
        assert!(
            page.contains("<option value=\"SystemPrompt\" selected>"),
            "{page}"
        );
        assert!(
            links(&page)
                .iter()
                .all(|link| link.starts_with("/sections/"))
        );
        found += links(&page).len();
        assert!(found <= 60, "a page is repeated");
        let Some(next) = next_page(&page) else {
            break;
        };
        page = follow(&browser, next);
    }
    assert_eq!(found, 60);
    for kind in [
        "ToolDefinitions",
        "Conversation",
        "Summary",
        "ProviderContext",
    ] {
        assert!(
            page.contains(&format!("<option value=\"{kind}\">")),
            "{kind}"
        );
    }
    assert!(!browser.page("/turns/t").contains("SystemPrompt"));
}

#[test]
fn further_direct_matches_are_announced() {
    let fixture = turn();
    let add = |id: &str, seq: i64, column: &str| {
        fixture.step(id, "t", seq, "Prose", "response", "x");
        fixture.set(id, &format!("{column} = 'name'"));
    };
    let browser = fixture.browse();
    for (column, limit) in [("response_id", 4), ("exchange_id", 4)] {
        for n in 0..=limit {
            add(&format!("{column}-{n}"), n, column);
            let page = browser.page("/search?q=name");
            assert_eq!(links(&page).len() as i64, (n + 1).min(limit));
            assert_eq!(
                page.contains("There are more matches."),
                n == limit,
                "{page}"
            );
            assert!(!page.contains("Enter more of the ID"));
        }
        fixture
            .db
            .execute("UPDATE step SET response_id = NULL", [])
            .unwrap();
    }
    for (query, more) in [("response_id", true), ("response_id-4", false)] {
        let page = browser.page(&format!("/search?q={query}"));
        let notice = "There are more matches. Enter more of the ID to find a single one.";
        assert_eq!(page.contains(notice), more, "{page}");
    }
    fixture
        .db
        .execute("DELETE FROM step WHERE seq > 1", [])
        .unwrap();
    let page = browser.page("/search?q=response_id");
    assert_eq!(links(&page).len(), 2);
    assert!(!page.contains("There are more matches."), "{page}");
}
