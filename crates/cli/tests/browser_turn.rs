#![cfg(unix)]

use serde_json::{Value, json};
use tempfile::tempdir;

#[allow(dead_code)]
#[path = "common/browser.rs"]
mod fixture;
#[allow(dead_code)]
#[path = "common/proxy.rs"]
mod proxy;
use fixture::{Browser, Fixture, exchange, follow, next_page};

const PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=";

/// The card of a step, including the results shown under a call.
fn card<'a>(page: &'a str, id: &str) -> &'a str {
    let start = page
        .find(&format!("<li id=\"step-{id}\""))
        .unwrap_or_else(|| panic!("no card for {id}: {page}"));
    let card = &page[start..];
    let end = card[1..]
        .find("<li id=\"step-")
        .map_or(card.len(), |end| end + 1);
    &card[..end]
}

/// The IDs of the steps that have a card of their own.
fn cards(page: &str) -> Vec<&str> {
    page.split("<li id=\"step-")
        .skip(1)
        .map(|rest| rest.split_once('"').unwrap().0)
        .collect()
}

fn assert_shows(page: &str, expected: &[&str]) {
    for text in expected {
        assert!(page.contains(text), "{text}: {page}");
    }
}

fn assert_in_order(page: &str, expected: &[&str]) {
    let mut rest = page;
    for text in expected {
        let at = rest.find(text).unwrap_or_else(|| panic!("{text}: {page}"));
        rest = &rest[at + text.len()..];
    }
}

/// A store with the work turn `t`.
fn turn() -> Fixture {
    let fixture = Fixture::new();
    fixture.session("s", 1);
    fixture.turn("t", "s", 1, "work", "completed", 1);
    fixture
}

fn answers(fixture: &Fixture, result: &str, call: &str) {
    fixture.set(result, &format!("parent_id = '{call}'"));
}

/// The hash of a step's content and the path of its file.
fn blob(fixture: &Fixture, step: &str) -> (String, std::path::PathBuf) {
    let sql = "SELECT content_hash FROM step WHERE step_id = ?1";
    let hash: String = fixture.db.query_row(sql, [step], |row| row.get(0)).unwrap();
    let blobs = fixture.dir.path().join("blobs");
    let path = blobs.join(&hash[..2]).join(&hash[2..4]).join(&hash);
    (hash, path)
}

struct Recording {
    dir: tempfile::TempDir,
    origin: tokio::net::TcpListener,
    proxy: proxy::Proxy,
    path: &'static str,
}

impl Recording {
    async fn start(protocol: &str, path: &'static str) -> anyhow::Result<Self> {
        let dir = tempdir()?;
        let origin = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let routes = [(protocol, format!("http://{}", origin.local_addr()?))];
        let proxy = proxy::Proxy::record_protocols(dir.path(), &routes, false, None).await?;
        Ok(Self {
            dir,
            origin,
            proxy,
            path,
        })
    }

    async fn send(&self, messages: &Value, answer: &Value) -> anyhow::Result<()> {
        let request = json!({"model": "m", "max_tokens": 9, "messages": messages}).to_string();
        let address = self.proxy.addresses[0];
        exchange(
            address,
            &self.origin,
            self.path,
            &request,
            &answer.to_string(),
        )
        .await
    }

    async fn finish(self) -> anyhow::Result<Recorded> {
        self.proxy.stop().await?;
        Ok(Recorded {
            browser: Browser::start(self.dir.path()),
            dir: self.dir,
        })
    }
}

struct Recorded {
    browser: Browser,
    dir: tempfile::TempDir,
}

impl Recorded {
    fn one(&self, sql: &str) -> String {
        let db = rusqlite::Connection::open(self.dir.path().join("store.db")).unwrap();
        db.query_row(sql, [], |row| row.get(0)).unwrap()
    }

    fn step(&self, kind: &str) -> String {
        self.one(&format!("SELECT step_id FROM step WHERE kind = '{kind}'"))
    }

    /// The pages of the work turns.
    fn pages(&self) -> Vec<String> {
        let ids = self.one(
            "SELECT group_concat(turn_id) FROM
                            (SELECT turn_id FROM turn WHERE kind = 'work' ORDER BY seq)",
        );
        ids.split(',')
            .map(|id| self.browser.page(&format!("/turns/{id}")))
            .collect()
    }
}

#[tokio::test]
async fn a_recorded_turn_shows_its_steps_and_opening_context() -> anyhow::Result<()> {
    let recording = Recording::start("openai", "/v1/chat/completions").await?;
    let answer = |id: &str, message: Value| {
        json!({"id": id, "model": "served", "choices": [{"message": message}],
               "usage": {"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7}})
    };
    let call = json!({"content": "before the call", "tool_calls": [
        {"id": "call_1", "type": "function",
         "function": {"name": "bash", "arguments": "{\"command\":\"ls\"}"}}
    ]});
    let mut messages = vec![json!({"role": "user", "content": "the question"})];
    recording
        .send(&json!(messages), &answer("r1", call.clone()))
        .await?;
    messages.push(json!({"role": "assistant", "content": call["content"],
                         "tool_calls": call["tool_calls"]}));
    messages.push(json!({"role": "tool", "tool_call_id": "call_1", "content": "the output"}));
    recording
        .send(&json!(messages), &answer("r2", json!({"content": "done"})))
        .await?;
    messages.push(json!({"role": "assistant", "content": "done"}));
    messages.push(json!({"role": "user", "content": "and more?"}));
    recording
        .send(&json!(messages), &answer("r3", json!({"content": "more"})))
        .await?;
    let recorded = recording.finish().await?;

    let [first, second] = recorded.pages().try_into().unwrap();
    assert_in_order(
        &first,
        &[
            "work turn",
            "<dt>Total</dt><dd>14</dd>",
            "Token-weighted across 2 provider responses.",
            "Steps in model order",
            "the question",
            "before the call",
            "<h3 class=\"tool-name\">bash</h3>",
            "&quot;command&quot;: &quot;ls&quot;",
            "class=\"tool-result\"",
            ">the output</pre>",
            "done",
        ],
    );
    assert_eq!(first.matches("the output").count(), 1);
    assert!(!cards(&first).contains(&recorded.step("ToolResult").as_str()));
    assert_in_order(
        &second,
        &[
            "Show opening context · 5 steps",
            "Recalled from earlier steps; these are not new executions.",
            "the question",
            "before the call",
            "bash",
            "the output",
            "done",
            "and more?",
        ],
    );

    // Each title in the session page leads to its turn.
    let session = recorded.one("SELECT session_id FROM session");
    let page = recorded.browser.page(&format!("/sessions/{session}"));
    let link = page.split("class=\"row-title\" href=\"").nth(1).unwrap();
    let (link, rest) = link.split_once('"').unwrap();
    assert!(rest.starts_with(">the question<"), "{rest}");
    assert!(recorded.browser.page(link).contains("the output"));
    Ok(())
}

#[tokio::test]
async fn an_interrupted_turn_shows_the_recorded_steps() -> anyhow::Result<()> {
    use tokio::io::AsyncReadExt;
    let recording = Recording::start("openai", "/v1/chat/completions").await?;
    let request = json!({"model": "m", "messages": [{"role": "user", "content": "the question"}]})
        .to_string();
    let wire = format!(
        "POST {} HTTP/1.1\r\nHost: local\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{request}",
        recording.path,
        request.len()
    );
    let mut client = recording.proxy.request(wire.as_bytes()).await?;
    drop(proxy::peer(&recording.origin).await?);
    client.read_to_end(&mut Vec::new()).await?;
    let recorded = recording.finish().await?;
    let [page] = recorded.pages().try_into().unwrap();
    assert_eq!(cards(&page).len(), 2);
    assert_shows(
        &page,
        &[
            "<span class=\"badge\">active</span>",
            "Show opening context · 0 steps",
            "<p>the question</p>",
            "No provider usage reported.",
        ],
    );
    Ok(())
}

#[tokio::test]
async fn provider_steps_and_opaque_thinking_are_explained() -> anyhow::Result<()> {
    let recording = Recording::start("anthropic", "/v1/messages").await?;
    // Decodes to a payload with the label `thinking` and three opaque bytes.
    let signature =
        "azure:EhEKCkIIdGhpbmtpbmcqAwECAw==.eyJlbmRwb2ludF9zbHVnIjoidmVuZG9yL21vZGVsIn0=";
    let blocks = json!([
        {"type": "thinking", "thinking": "", "signature": signature},
        {"type": "server_tool_use", "id": "srv_1", "name": "web_search", "input": {"query": "q"}},
        {"type": "web_search_tool_result", "tool_use_id": "srv_1",
         "content": [{"type": "web_search_result", "title": "THE_RESULT"}]},
        {"type": "text", "text": "done"},
    ]);
    let answer = |id: &str, content: &Value| {
        json!({"id": id, "type": "message", "role": "assistant", "model": "served",
               "content": content, "stop_reason": "end_turn",
               "usage": {"input_tokens": 5, "cache_creation_input_tokens": 9, "output_tokens": 300,
                         "output_tokens_details": {"thinking_tokens": 212}}})
    };
    let question = json!({"role": "user", "content": "search"});
    recording
        .send(&json!([question]), &answer("m1", &blocks))
        .await?;
    let messages = json!([question, {"role": "assistant", "content": blocks},
                          {"role": "user", "content": "next"}]);
    recording
        .send(
            &messages,
            &answer("m2", &json!([{"type": "text", "text": "ok"}])),
        )
        .await?;
    let recorded = recording.finish().await?;
    let [first, second] = recorded.pages().try_into().unwrap();

    let call = recorded.step("ProviderToolCall");
    assert_in_order(
        card(&first, &call),
        &[
            ">ProviderToolCall<",
            ">server_tool_use<",
            "<h3 class=\"tool-name\">web_search</h3>",
            "Show ProviderToolCall · server_tool_use",
            "class=\"tool-result\"",
            ">web_search_tool_result<",
            "THE_RESULT",
        ],
    );
    // A result is shown only under its call.
    assert_eq!(first.matches("THE_RESULT").count(), 1);
    assert!(first.contains("<dt>Cache write</dt>"), "{first}");

    let opaque = recorded.step("OpaqueThinking");
    let bytes = signature.len();
    let why = format!("aria-describedby=\"why-{opaque}\"");
    let tip = format!("role=\"tooltip\" id=\"why-{opaque}\"");
    assert_shows(
        card(&first, &opaque),
        &[
            "kind-opaquethinking",
            "as a signature without text",
            &why,
            &tip,
            ">Why?</button>",
            &format!("<dt>Signature bytes received</dt><dd>{bytes}</dd>"),
            "<dt>Opaque payload bytes</dt><dd>3</dd>",
            "<dt>Signature label</dt><dd>thinking</dd>",
            "<dt>Relay prefix</dt><dd>azure</dd>",
            "<dt>Relay endpoint</dt><dd>vendor/model</dd>",
            "<dt>Response reasoning tokens</dt><dd>212</dd>",
            "Show signed block",
        ],
    );
    let received = format!("{bytes} signature bytes received without displayable text");
    assert!(
        first.contains(&format!("1 opaque thinking block · {received}")),
        "{first}"
    );

    let entry =
        recorded.one("SELECT context_entry_id FROM context_entry WHERE kind = 'OpaqueThinking'");
    assert_shows(
        &second,
        &[
            "Show opening context · 5 steps · 1 opaque thinking",
            &format!("1 opaque thinking entry · {received}"),
            &format!("{bytes} signature bytes, no text delivered · label <code>thinking</code>"),
            &format!("aria-describedby=\"why-{entry}\""),
        ],
    );

    // The explanation names the settings of Claude Code only in its sessions.
    let generic = "A client gets readable thinking by asking";
    for page in [&first, &second] {
        assert!(page.contains(generic) && !page.contains("showThinkingSummaries"));
    }
    recorded.one(
        "UPDATE step SET user_agent = 'claude-cli/2.1' WHERE kind = 'UserMessage' RETURNING 'set'",
    );
    for page in recorded.pages() {
        assert!(
            page.contains("showThinkingSummaries") && !page.contains(generic),
            "{page}"
        );
    }
    Ok(())
}

#[test]
fn a_result_is_shown_under_its_call_or_on_its_own() {
    let fixture = turn();
    fixture.step("prose", "t", 1, "Prose", "response", "before the call");
    for (n, call, result) in [
        (2, "ToolCall", "ToolResult"),
        (4, "ProviderToolCall", "ProviderToolResult"),
    ] {
        let direction = if n == 2 { "request" } else { "response" };
        fixture.step(&format!("call{n}"), "t", n, call, "response", "bash\n{}");
        fixture.step(
            &format!("result{n}"),
            "t",
            n + 1,
            result,
            direction,
            &format!("RESULT{n}"),
        );
        answers(&fixture, &format!("result{n}"), &format!("call{n}"));
    }
    let browser = fixture.browse();
    for (query, expected, nested) in [
        ("", vec!["prose", "call2", "call4"], 2),
        ("?kind=ToolCall", vec!["call2"], 1),
        ("?direction=response", vec!["prose", "call2", "call4"], 2),
        ("?kind=ToolResult", vec!["result2"], 0),
        ("?direction=request", vec!["result2"], 0),
        (
            "?kind=ProviderToolResult&direction=response",
            vec!["result4"],
            0,
        ),
        ("?kind=SystemMessage", vec![], 0),
    ] {
        let page = browser.page(&format!("/turns/t{query}"));
        assert_eq!(cards(&page), expected, "{query}");
        assert_eq!(
            page.matches("class=\"tool-result\"").count(),
            nested,
            "{query}"
        );
        for result in ["RESULT2", "RESULT4"] {
            assert!(page.matches(result).count() <= 1, "{query}: {page}");
        }
        assert_eq!(
            page.contains("No steps match these filters."),
            expected.is_empty()
        );
    }
    let page = browser.page("/turns/t?kind=ToolResult&direction=request");
    assert_shows(
        &page,
        &[
            "RESULT2",
            "<option value=\"ToolResult\" selected>",
            "<option value=\"request\" selected>",
        ],
    );
    let (head, _) = browser.send("GET", "/turns/unknown", &browser.address);
    assert!(head.starts_with("http/1.1 404"), "{head}");
}

#[test]
fn a_result_whose_call_is_in_another_turn_is_shown_in_both() {
    let fixture = turn();
    fixture.turn("h", "s", 0, "history", "completed", 2);
    fixture.step("call", "t", 0, "ToolCall", "response", "read\n{}");
    fixture.step("result", "h", 0, "ToolResult", "request", "THE_RESULT");
    answers(&fixture, "result", "call");
    let browser = fixture.browse();
    for (turn, expected) in [("t", "call"), ("h", "result")] {
        let page = browser.page(&format!("/turns/{turn}"));
        assert_eq!(cards(&page), [expected]);
        assert_eq!(page.matches("THE_RESULT").count(), 1);
    }
}

#[test]
fn pages_of_a_large_turn_stay_small_and_complete() {
    let fixture = turn();
    fixture.step("context", "t", 0, "UserContext", "request", "");
    fixture.step("target", "t", 1, "UserMessage", "request", "the question");
    let large = "x".repeat(10 * 1024 * 1024);
    fixture.step("first", "t", 2, "Prose", "response", &large);
    fixture
        .db
        .execute_batch(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 5000)
             INSERT INTO context_entry SELECT 'e' || i, 'context', i, 'UserMessage', 'target',
                    (SELECT content_hash FROM step WHERE step_id = 'target'), 'recalled' FROM n;
             WITH RECURSIVE n(i) AS (SELECT 3 UNION ALL SELECT i + 1 FROM n WHERE i < 1000)
             INSERT INTO step(step_id, turn_id, session_id, seq, kind, direction, provenance,
                              content_hash, bytes, ts_us, exchange_id)
             SELECT 'p' || i, 't', 's', i, 'Prose', 'response', 'observed', content_hash, bytes,
                    i, 'p' FROM n, step WHERE step_id = 'first';",
        )
        .unwrap();
    // The result at the start of the second page is shown under its call.
    fixture.set("p49", "kind = 'ToolCall'");
    fixture.set("p50", "kind = 'ToolResult', parent_id = 'p49'");

    let browser = fixture.browse();
    let mut page = browser.page("/turns/t");
    assert_eq!(page.matches("class=\"context-step\"").count(), 50);
    assert!(page.contains("Showing the first 50 of 5000 steps."));
    let mut shown = Vec::new();
    loop {
        assert!(page.len() < 1_500_000, "{}", page.len());
        shown.extend(cards(&page).iter().map(|id| id.to_string()));
        match next_page(&page) {
            Some(link) => {
                assert_eq!(cards(&page).len(), 50);
                page = follow(&browser, link);
            }
            None => break,
        }
    }
    let mut expected: Vec<_> = ["context", "target", "first"].map(str::to_owned).into();
    expected.extend((3..=1000).filter(|n| *n != 50).map(|n| format!("p{n}")));
    assert_eq!(shown, expected);

    for (size, count) in [("25", 25), ("100", 100), ("1", 25), ("5000", 100)] {
        let page = browser.page(&format!("/turns/t?size={size}&kind=Prose"));
        assert_eq!(cards(&page).len(), count, "{size}");
        assert!(
            next_page(&page)
                .unwrap()
                .contains(&format!("kind=Prose&amp;direction=&amp;size={count}"))
        );
    }
}

#[test]
fn long_content_is_cut_and_offered_in_full() {
    let fixture = turn();
    let arguments = |length: usize| {
        format!(
            "edit\n{}",
            json!({"text": format!("{}END_OF_CALL", "y".repeat(length))})
        )
    };
    fixture.step(
        "short",
        "t",
        1,
        "ToolCall",
        "response",
        &arguments(3 * 1024),
    );
    fixture.step(
        "long",
        "t",
        2,
        "ToolCall",
        "response",
        &arguments(20 * 1024),
    );
    // The preview ends inside a character.
    let output = format!("x{}END_OF_RESULT", "é".repeat(1500));
    fixture.step("result", "t", 3, "ToolResult", "request", &output);
    answers(&fixture, "result", "long");
    let thought = format!(
        "**Long** thought.\n\n{}END_OF_THOUGHT",
        "pondering ".repeat(400)
    );
    fixture.step("thought", "t", 4, "Thinking", "response", &thought);
    fixture.step(
        "inline",
        "t",
        5,
        "InlineThinking",
        "response",
        "inline thought",
    );
    let block = json!({"type": "x", "name": "n", "end": "END_OF_BLOCK", "a": "z".repeat(3000)});
    fixture.step(
        "block",
        "t",
        6,
        "ProviderUnknown",
        "response",
        &block.to_string(),
    );
    fixture.step("exact", "t", 7, "Prose", "response", &"x".repeat(2048));
    fixture.step("binary", "t", 8, "Prose", "response", "replaced");
    let binary = threadline_store::Store::open(fixture.dir.path())
        .unwrap()
        .put("text", &[0xff, 0xfe])
        .unwrap();
    fixture.set("binary", &format!("content_hash = '{binary}'"));

    // Only message parts are images, not a word in the text.
    let word = format!("the \"image\" key {}END_OF_WORD", "z ".repeat(2000));
    fixture.step("word", "t", 9, "UserMessage", "request", &word);

    let browser = fixture.browse();
    let page = browser.page("/turns/t");
    let offer = |id: &str| format!("data-full-url=\"/steps/{id}/content\"");
    for (id, end) in [
        ("long", "END_OF_CALL"),
        ("result", "END_OF_RESULT"),
        ("thought", "END_OF_THOUGHT"),
        ("block", "END_OF_BLOCK"),
        ("word", "END_OF_WORD"),
    ] {
        assert!(page.contains(&offer(id)), "{id}");
        let full = browser.page(&format!("/steps/{id}/content"));
        assert!(
            full.contains(end) && !full.contains("<html"),
            "{id}: {full}"
        );
    }
    assert!(!card(&page, "long").contains("END_OF_CALL"));
    assert!(!page.contains("END_OF_RESULT") && !page.contains("END_OF_THOUGHT"));
    assert!(!page.contains("END_OF_WORD"));
    assert!(card(&page, "long").contains(&format!(">x{}</pre>", "é".repeat(1023))));
    assert!(!page.contains('\u{fffd}'));
    for id in ["short", "inline", "exact"] {
        assert!(!page.contains(&offer(id)), "{id}");
    }
    assert!(card(&page, "short").contains("END_OF_CALL"));
    // The full content replaces the name and the arguments of a call.
    assert_in_order(
        card(&page, "long"),
        &[
            "class=\"step-preview\" data-preview><h3 class=\"tool-name\">edit</h3>",
            "class=\"full-content\"",
            "Show full content · 20,5",
            "class=\"tool-result\"",
        ],
    );
    let thinking = "<div class=\"step-preview\" data-preview><div class=\"markdown\"><p>";
    assert!(
        card(&page, "thought").contains(&format!("{thinking}<strong>Long</strong> thought.</p>"))
    );
    assert!(card(&page, "inline").contains(&format!("{thinking}inline thought</p>")));
    assert!(card(&page, "binary").contains("No text content."));

    let (head, _) = browser.send("GET", "/steps/unknown/content", &browser.address);
    assert!(head.starts_with("http/1.1 404"), "{head}");
}

#[test]
fn content_above_32_mib_has_only_a_preview() {
    let fixture = turn();
    let long = "x".repeat(32 * 1024 * 1024);
    let array = format!("[{{\"type\": \"text\", \"text\": \"{long}\"}}]");
    for (seq, (id, kind, text)) in [
        ("prose", "Prose", format!("{long}x")),
        ("array", "ToolResult", array),
        ("summary", "CompactionSummary", format!("{long}x")),
        ("last", "Prose", "an ordinary step".to_owned()),
    ]
    .iter()
    .enumerate()
    {
        fixture.step(id, "t", seq as i64, kind, "response", text);
    }
    fixture.step("limit", "t", 9, "Prose", "response", &long);
    let browser = fixture.browse();
    let page = browser.page("/turns/t");
    assert!(page.len() < 100_000, "{}", page.len());
    assert!(card(&page, "last").contains("an ordinary step"));
    for id in ["prose", "array", "summary"] {
        let card = card(&page, id);
        assert!(card.contains(&"x".repeat(2000)), "{id}");
        assert!(card.contains("longer than 32 MiB"), "{id}");
        assert!(!card.contains("Show full content"), "{id}");
        let (head, body) = browser.send("GET", &format!("/steps/{id}/content"), &browser.address);
        assert!(head.starts_with("http/1.1 500"), "{head}");
        assert!(
            body.contains("the content is too long to display"),
            "{body}"
        );
    }
    assert!(card(&page, "limit").contains("Show full content · 33,554,432 bytes"));
    assert!(browser.page("/steps/limit/content").len() > long.len());
}

#[tokio::test]
async fn an_image_in_indented_json_is_shown() -> anyhow::Result<()> {
    let recording = Recording::start("openai", "/v1/chat/completions").await?;
    let request = json!({"model": "m", "messages": [{"role": "user", "content": [
        {"type": "text", "text": "look"},
        {"type": "image_url", "image_url": {"url": format!("data:image/png;base64,{PNG}")}},
    ]}]});
    let request = serde_json::to_string_pretty(&request)?;
    let answer = json!({"id": "r", "model": "served", "choices": [{"message": {"content": "hi"}}]});
    exchange(
        recording.proxy.addresses[0],
        &recording.origin,
        recording.path,
        &request,
        &answer.to_string(),
    )
    .await?;
    let recorded = recording.finish().await?;
    let id = recorded.step("UserMessage");
    let [page] = recorded.pages().try_into().unwrap();
    let image = format!("src=\"/steps/{id}/images/1\"");
    assert_in_order(card(&page, &id), &["<p>look</p>", &image]);
    assert!(!page.contains("iVBOR"), "{page}");
    Ok(())
}

#[test]
fn text_beside_an_image_is_cut_like_any_other() {
    let fixture = turn();
    let image = json!({"type": "image", "source":
        {"type": "base64", "media_type": "image/png", "data": PNG.repeat(100)}});
    let long = format!("x{}END_OF_TEXT", "é".repeat(1500));
    for (seq, (id, text)) in [("long", long.as_str()), ("short", "look")]
        .iter()
        .enumerate()
    {
        let content = json!([{"type": "text", "text": text}, image]).to_string();
        fixture.step(id, "t", seq as i64, "UserMessage", "request", &content);
    }
    let browser = fixture.browse();
    let page = browser.page("/turns/t");
    for id in ["long", "short"] {
        assert!(card(&page, id).contains(&format!("src=\"/steps/{id}/images/1\"")));
    }
    let long = card(&page, "long");
    assert!(
        long.contains(&format!("<p>x{}</p>", "é".repeat(1023))),
        "{long}"
    );
    assert!(
        long.contains("data-full-url=\"/steps/long/content\""),
        "{long}"
    );
    assert!(browser.page("/steps/long/content").contains("END_OF_TEXT"));
    assert!(!card(&page, "short").contains("Show full content"));
}

#[test]
fn attachments_without_an_image_are_named() {
    let fixture = turn();
    let document = json!({"type": "document", "source": {"data": "RE9DVU1FTlQ="}});
    let text = json!({"type": "text", "text": "read this"});
    for (seq, (id, content)) in [
        ("document", json!([text, document])),
        // Other JSON is shown as stored.
        (
            "result",
            json!([text, {"type": "result", "value": "THE_VALUE"}]),
        ),
        ("text", json!([text])),
    ]
    .iter()
    .enumerate()
    {
        fixture.step(
            id,
            "t",
            seq as i64,
            "ToolResult",
            "request",
            &content.to_string(),
        );
    }
    let browser = fixture.browse();
    let page = browser.page("/turns/t");
    for page in [
        card(&page, "document"),
        &browser.page("/steps/document/content"),
    ] {
        assert!(page.contains("read this\n[document]"), "{page}");
        assert!(!page.contains("RE9D"), "{page}");
    }
    assert!(card(&page, "result").contains("THE_VALUE"));
    assert!(card(&page, "text").contains("<pre class=\"text\" tabindex=\"0\">[{"));
}

#[test]
fn a_signature_total_is_never_partial() {
    let fixture = turn();
    let block = |signature: Value| {
        json!({"type": "thinking", "thinking": "", "signature": signature}).to_string()
    };
    fixture.step("context", "t", 0, "UserContext", "request", "");
    for (seq, (id, signature)) in [("a", "not a signature!"), ("b", "abcd")]
        .iter()
        .enumerate()
    {
        let block = block(json!(signature));
        fixture.step(
            id,
            "t",
            seq as i64 + 1,
            "OpaqueThinking",
            "response",
            &block,
        );
        fixture
            .db
            .execute(
                "INSERT INTO context_entry SELECT 'e' || step_id, 'context', seq, kind, step_id,
                        content_hash, 'recalled' FROM step WHERE step_id = ?1",
                [id],
            )
            .unwrap();
    }
    let browser = fixture.browse();
    let page = browser.page("/turns/t");
    for noun in ["blocks", "entries"] {
        assert!(
            page.contains(&format!("2 opaque thinking {noun} · 20 signature bytes")),
            "{page}"
        );
    }
    assert_shows(
        card(&page, "a"),
        &[
            "<dt>Signature bytes received</dt><dd>16</dd>",
            "<dt>Opaque payload bytes</dt><dd>not decodable</dd>",
        ],
    );

    fixture.step(
        "c",
        "t",
        3,
        "OpaqueThinking",
        "response",
        &block(Value::Null),
    );
    let page = browser.page("/turns/t");
    assert!(
        page.contains("3 opaque thinking blocks · — signature bytes"),
        "{page}"
    );
    assert!(card(&page, "c").contains("not readable"), "{page}");

    let (hash, path) = blob(&fixture, "b");
    std::fs::write(&path, block(json!("dcba"))).unwrap();
    // The total covers the whole turn, also if a filter hides the block.
    for expected in ["hash mismatch for blob", "read blob"] {
        let (head, body) = browser.send("GET", "/turns/t?kind=Prose", &browser.address);
        assert!(head.starts_with("http/1.1 500"), "{head}");
        assert!(body.contains(&format!("{expected} {hash}")), "{body}");
        let _ = std::fs::remove_file(&path);
    }
}

#[test]
fn a_compaction_summary_is_shown_whole_with_its_files_folded() {
    let fixture = turn();
    let summary = format!(
        "Compacted into the following summary:\n\n<summary>\n## Goal\n\
         Keep `<think>...</think>` as literal Markdown.\n{}\n<read-files>\n/src/main.rs\n\
         /src/lib.rs\n</read-files>\n\n<modified-files>\n/src/store.rs\n</modified-files>\n</summary>",
        "Detail beyond the preview.\n".repeat(100)
    );
    fixture.step("c", "t", 1, "CompactionSummary", "request", &summary);
    let page = fixture.browse_page("/turns/t");
    assert_in_order(
        &page,
        &[
            "Compacted into",
            "<h3>Goal</h3>",
            "<code>&lt;think&gt;...&lt;/think&gt;</code>",
            "Read files · 2 paths",
            "<code>/src/main.rs</code>",
            "Modified files · 1 path<",
            "<code>/src/store.rs</code>",
        ],
    );
    for hidden in [
        "read-files",
        "modified-files",
        "summary&gt;",
        "Show full content",
    ] {
        assert!(!page.contains(hidden), "{hidden}: {page}");
    }
}

#[test]
fn images_are_shown_without_their_data() {
    let fixture = turn();
    let openai =
        json!({"type": "image_url", "image_url": {"url": format!("data:image/png;base64,{PNG}")}});
    let anthropic = json!({"type": "image", "source":
        {"type": "base64", "media_type": "image/png", "data": PNG}});
    let text = |text: &str| json!({"type": "text", "text": text});
    let messages = [
        (
            "openai",
            "UserMessage",
            json!([text("look **here**"), openai]),
        ),
        // The image follows more text than a preview shows.
        (
            "anthropic",
            "UserMessage",
            json!([text(&"long ".repeat(1000)), anthropic]),
        ),
        (
            "result",
            "ToolResult",
            json!([text("a picture"), anthropic]),
        ),
        (
            "other",
            "UserMessage",
            json!([
                {"type": "document", "source": {"data": "RE9D"}},
                {"type": "image", "source": {"type": "url", "url": "https://example.com/a?b&c"}},
                {"type": "image", "source": {"type": "url", "url": "javascript:alert(1)"}},
                {"type": "image", "source": {"media_type": "image/svg+xml", "data": "PHN2Zz4="}},
                {"type": "image_url", "image_url": {"url": "data:image/gif;base64,QUFB"}},
            ]),
        ),
    ];
    fixture.step("call", "t", 0, "ToolCall", "response", "read\n{}");
    for (seq, (id, kind, content)) in messages.iter().enumerate() {
        fixture.step(
            id,
            "t",
            seq as i64 + 1,
            kind,
            "request",
            &content.to_string(),
        );
    }
    answers(&fixture, "result", "call");
    // The same content in an answer is text and keeps all its data.
    let look = json!([text("look"), anthropic, {"type": "result", "value": "THE_VALUE"}]);
    for (seq, (id, kind)) in [("prose", "Prose"), ("thought", "Thinking")]
        .iter()
        .enumerate()
    {
        fixture.step(id, "t", seq as i64 + 9, kind, "response", &look.to_string());
    }

    let browser = fixture.browse();
    let page = browser.page("/turns/t");
    for (id, shown) in [
        ("openai", "look <strong>here</strong>"),
        ("anthropic", "long long"),
        ("result", "a picture"),
    ] {
        let image = format!("<img class=\"embedded-image\" src=\"/steps/{id}/images/1\"");
        let own = if id == "result" { "call" } else { id };
        assert_in_order(card(&page, own), &[shown, &image]);
        let cut = card(&page, own).contains("Show full content");
        assert_eq!(cut, id == "anthropic");
        assert!(!card(&page, own).contains("iVBOR"));
        assert!(
            browser
                .page(&format!("/steps/{id}/content"))
                .contains(&image)
        );
    }
    let other = card(&page, "other");
    assert_in_order(
        other,
        &[
            "[document]",
            "External image omitted: <a href=\"https://example.com/a?b&amp;c\" target=\"_blank\" rel=\"nofollow noopener noreferrer\">",
            "External image omitted</p>",
            "Unsupported captured image media type: image/svg+xml",
            "src=\"/steps/other/images/4\"",
        ],
    );
    assert!(!other.contains("javascript:"), "{other}");
    for id in ["prose", "thought"] {
        for page in [
            card(&page, id),
            &browser.page(&format!("/steps/{id}/content")),
        ] {
            assert!(
                page.contains("THE_VALUE") && page.contains("iVBOR"),
                "{page}"
            );
            assert!(!page.contains("<img"), "{page}");
        }
    }

    for path in ["openai/images/1", "anthropic/images/1"] {
        let (head, body) = browser.send_bytes(&format!("/steps/{path}"));
        assert!(head.contains("content-type: image/png"), "{head}");
        assert!(head.contains("x-content-type-options: nosniff"), "{head}");
        assert!(body.starts_with(b"\x89PNG\r\n\x1a\n"), "{body:?}");
    }
    for path in [
        "openai/images/0",
        "openai/images/9",
        "prose/images/1",
        "call/images/1",
        "unknown/images/1",
        "other/images/1",
        "other/images/2",
        "other/images/3",
        "other/images/4",
    ] {
        let (head, _) = browser.send_bytes(&format!("/steps/{path}"));
        assert!(head.starts_with("http/1.1 404"), "{path}: {head}");
    }
}

#[test]
fn recorded_markdown_cannot_run_or_load_anything() {
    let fixture = turn();
    let text = "# Title\n\n**bold** [link](https://example.com) [bad](javascript:alert(1)) \
        ![pixel](https://example.com/pixel) <script>window.attack=true</script>\n\n\
        <form action=\"https://example.com\"><input name=\"x\"></form>\n\n\
        <b title=\"<a onclick=alert(1) \" onclick=\"alert(1)\">raw</b>\n\n\
        - [x] ticked\n\n```\ncode <a>\n```\n\n| a | b |\n|---|---|\n| 1 | 2 |\n";
    fixture.step("m", "t", 1, "UserMessage", "request", text);
    fixture.step(
        "r",
        "t",
        2,
        "ToolResult",
        "request",
        "<script>result</script>",
    );
    fixture.step(
        "c",
        "t",
        3,
        "ToolCall",
        "response",
        "<img src=x>\nnot json <b>",
    );
    let page = fixture.browse_page("/turns/t");
    let message = card(&page, "m");
    assert_shows(
        message,
        &[
            "<h3>Title</h3>",
            "<strong>bold</strong>",
            "href=\"https://example.com\"",
            "target=\"_blank\"",
            "rel=\"nofollow noopener noreferrer\"",
            "[x] ticked",
            "<pre tabindex=\"0\"><code>code &lt;a&gt;",
            "<td>1</td>",
        ],
    );
    for active in [
        "<script",
        "attack",
        "javascript:",
        "<img",
        "<form",
        "<input",
        " onclick=\"",
    ] {
        assert!(!message.contains(active), "{active}: {message}");
    }
    assert_eq!(message.matches("onclick").count(), 1, "{message}");
    assert!(
        message.contains("title=\"&lt;a onclick=alert(1) \""),
        "{message}"
    );
    assert!(card(&page, "r").contains("&lt;script&gt;result&lt;/script&gt;"));
    assert_shows(
        card(&page, "c"),
        &["&lt;img src=x&gt;", "not json &lt;b&gt;"],
    );
}

#[test]
fn a_missing_file_is_reported_with_its_hash() {
    let fixture = turn();
    fixture.step("m", "t", 1, "UserMessage", "request", "the question");
    let (hash, path) = blob(&fixture, "m");
    // A preview is not checked, but the full content is.
    std::fs::write(&path, "damaged text").unwrap();
    let browser = fixture.browse();
    assert!(browser.page("/turns/t").contains("damaged text"));
    let (head, body) = browser.send("GET", "/steps/m/content", &browser.address);
    assert!(head.starts_with("http/1.1 500"), "{head}");
    assert!(
        body.contains(&format!("hash mismatch for blob {hash}")),
        "{body}"
    );
    std::fs::remove_file(path).unwrap();
    let (head, body) = browser.send("GET", "/turns/t", &browser.address);
    assert!(head.starts_with("http/1.1 500"), "{head}");
    assert!(body.contains(&format!("read blob {hash}")), "{body}");
}
