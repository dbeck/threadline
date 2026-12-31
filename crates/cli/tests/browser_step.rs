#![cfg(unix)]

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde_json::json;
use threadline_store::Store;

#[allow(dead_code)]
#[path = "common/browser.rs"]
mod fixture;
#[allow(dead_code)]
#[path = "common/proxy.rs"]
mod proxy;
use fixture::{Browser, Recording, assert_in_order, assert_shows, blob, follow, next_page, turn};

const WINDOW: usize = 128 * 1024;
const PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=";

/// The shown text of the content section, without the line break that HTML drops.
fn content(page: &str) -> &str {
    let (_, content) = page.split_once("id=\"content-title\"").unwrap();
    let (_, text) = content.split_once("<pre class=\"text").unwrap();
    let (_, text) = text.split_once('>').unwrap();
    let (text, _) = text.split_once("</pre>").unwrap();
    text.strip_prefix('\n').unwrap_or(text)
}

fn next_window(page: &str) -> Option<&str> {
    window_link(page, "Next")
}

fn window_link<'a>(page: &'a str, label: &str) -> Option<&'a str> {
    let (before, _) = page.split_once(&format!("\">{label} window"))?;
    Some(before.rsplit_once('"').unwrap().1)
}

fn assert_status(browser: &Browser, path: &str, status: u16, message: &str) {
    let (head, body) = browser.send("GET", path, &browser.address);
    assert!(
        head.starts_with(&format!("http/1.1 {status}")),
        "{path}: {head}"
    );
    assert!(body.contains(message), "{path}: {body}");
}

#[tokio::test]
async fn recorded_steps_sections_and_content_can_be_opened() -> anyhow::Result<()> {
    let recording = Recording::start("openai", "/v1/chat/completions", true).await?;
    let messages = json!([
        {"role": "system", "content": "THE_SYSTEM_PROMPT"},
        {"role": "user", "content": "the **question**"},
    ]);
    let answer = json!({"id": "resp-1", "model": "served", "choices": [
        {"message": {"content": "the answer"}, "finish_reason": "stop"}],
        "usage": {"prompt_tokens": 1200, "completion_tokens": 0, "total_tokens": 1200}});
    recording.send(&messages, &answer).await?;
    let recorded = recording.finish().await?;
    let browser = &recorded.browser;

    let answer = recorded.step("Prose");
    let turn_page = recorded.pages().remove(0);
    assert!(turn_page.contains(&format!("<a href=\"/steps/{answer}\">Open step</a>")));
    let page = browser.page(&format!("/steps/{answer}"));
    let hash = recorded.one("SELECT content_hash FROM step WHERE kind = 'Prose'");
    assert_shows(
        &page,
        &[
            "<h1>Prose step</h1>",
            &format!("<code>$Prose:{answer}:{hash}</code>"),
            "<dt>Response ID</dt><dd>resp-1</dd>",
            "<dt>Served model</dt><dd>served</dd>",
            "<dt>Finish reason</dt><dd>stop</dd>",
            "<dt>Prompt tokens</dt><dd>1,200</dd>",
            "<dt>Completion tokens</dt><dd>0</dd>",
            "<dt>Cached tokens</dt><dd>—</dd>",
            "<dt>Reasoning tokens</dt><dd>—</dd>",
            "Bytes 0–10 of 10 · hash verified",
            "<p>the answer</p>",
        ],
    );
    assert!(!page.contains("Cache write"), "{page}");

    // The shown exchange ID is accepted by the raw exchange commands.
    let exchange = recorded.one("SELECT exchange_id FROM step WHERE kind = 'Prose'");
    assert!(page.contains(&format!("<code>{exchange}</code>")), "{page}");
    let shown = proxy::exchange(recorded.dir.path(), "show")
        .args(["--exchange-id", &exchange])
        .output()?;
    assert!(shown.status.success(), "{shown:?}");
    let chunk = recorded.one(
        "SELECT value FROM event, json_tree(blobs)
         WHERE event.type = 'raw_request_chunk' AND length(value) = 64 LIMIT 1",
    );
    let page = browser.page(&format!("/blobs/{chunk}"));
    assert!(content(&page).contains("THE_SYSTEM_PROMPT"), "{page}");

    let question = browser.page(&format!("/steps/{}", recorded.step("UserMessage")));
    assert!(question.contains("<strong>question</strong>"));
    assert!(question.contains("<dt>Requested model</dt><dd>m</dd>"));
    assert!(!question.contains("Prompt tokens"), "{question}");

    let context = recorded.one("SELECT step_id FROM section WHERE kind = 'SystemPrompt' LIMIT 1");
    let section = recorded.one("SELECT section_id FROM section WHERE kind = 'SystemPrompt'");
    let page = browser.page(&format!("/steps/{context}"));
    assert_in_order(
        &page,
        &[
            "id=\"sections-title\"",
            &format!("href=\"/sections/{section}\""),
            "SystemPrompt</a>",
            "Context references",
        ],
    );
    let page = browser.page(&format!("/sections/{section}"));
    assert_shows(
        &page,
        &[
            "<h1>SystemPrompt section</h1>",
            &format!("<a href=\"/steps/{context}\">Parent step</a>"),
            "<dt>Bytes</dt><dd>17</dd>",
        ],
    );
    assert_eq!(content(&page), "THE_SYSTEM_PROMPT");
    Ok(())
}

#[test]
fn large_content_is_read_in_windows() {
    let fixture = turn();
    // Characters of two and four bytes cross the first two boundaries.
    let text = format!(
        "{}é{}🙂\ntail",
        "a".repeat(WINDOW - 1),
        "b".repeat(WINDOW - 4)
    );
    fixture.step("text", "t", 1, "ToolResult", "request", &text);
    let large = "x".repeat(10 * 1024 * 1024);
    fixture.step("large", "t", 2, "Prose", "response", &large);
    let bytes: Vec<u8> = (0..=255).cycle().take(WINDOW + 200).collect();
    let binary = Store::open(fixture.dir.path())
        .unwrap()
        .put("raw", &bytes)
        .unwrap();
    let browser = fixture.browse();

    let (hash, _) = blob(&fixture, "text");
    for base in ["/steps/text".to_owned(), format!("/blobs/{hash}")] {
        let mut page = browser.page(&base);
        assert!(!page.contains("Previous window"));
        let mut read = String::new();
        loop {
            assert!(page.contains("hash verified"));
            read.push_str(content(&page));
            let Some(link) = next_window(&page) else {
                break;
            };
            assert!(link.starts_with(&format!("{base}?offset=")), "{link}");
            assert!(read.len() < text.len(), "a window follows the end");
            page = follow(&browser, link);
            assert!(page.contains("Previous window"));
        }
        assert!(read == text);
    }
    // Both directions lead to the same windows, and an offset opens its window.
    let first = browser.page("/steps/text");
    let second = follow(&browser, window_link(&first, "Next").unwrap());
    let third = follow(&browser, window_link(&second, "Next").unwrap());
    assert_eq!(content(&third), "\ntail");
    let back = follow(&browser, window_link(&third, "← Previous").unwrap());
    assert!(back == second);
    assert!(follow(&browser, window_link(&back, "← Previous").unwrap()) == first);
    assert!(browser.page(&format!("/steps/text?offset={}", 2 * WINDOW - 1)) == second);
    assert!(second.contains(&format!("Bytes {}–{} of", WINDOW + 1, 2 * WINDOW + 1)));

    let page = browser.page("/steps/large");
    assert!(page.len() < 300_000, "{}", page.len());
    assert!(page.contains("Bytes 0–131072 of 10485760"));
    let page = browser.page("/steps/large?offset=99999999999");
    assert!(page.contains("Bytes 10354688–10485760 of 10485760"));
    assert!(page.contains("/steps/large?offset=10223616"));

    let page = browser.page(&format!("/blobs/{binary}"));
    assert!(page.contains("shown as hexadecimal"));
    assert!(
        content(&page).starts_with("00000000  00 01 02 03 04 05 06 07 08 09 0a 0b 0c 0d 0e 0f\n")
    );
    let page = follow(&browser, next_window(&page).unwrap());
    assert!(
        content(&page).starts_with("00020000  00 01"),
        "{}",
        content(&page)
    );
    assert_eq!(next_window(&page), None);

    let (head, body) = browser.send_bytes(&format!("/blobs/{binary}/download"));
    assert!(body == bytes);
    assert_shows(
        &head,
        &[
            "content-type: application/octet-stream",
            &format!("content-disposition: attachment; filename=\"{binary}.bin\""),
            "x-content-type-options: nosniff",
        ],
    );
}

#[test]
fn context_references_have_pages() {
    let fixture = turn();
    fixture.step("context", "t", 0, "UserContext", "request", "");
    fixture.step("target", "t", 1, "UserMessage", "request", "the question");
    fixture
        .db
        .execute_batch(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 250)
             INSERT INTO context_entry SELECT 'e' || i, 'context', i, 'UserMessage', 'target',
                    (SELECT content_hash FROM step WHERE step_id = 'target'), 'recalled' FROM n;",
        )
        .unwrap();
    let browser = fixture.browse();
    let mut page = browser.page("/steps/context");
    let (hash, _) = blob(&fixture, "target");
    assert_shows(
        &page,
        &[
            "<a href=\"/steps/target\">target</a>",
            &format!("<a href=\"/blobs/{hash}\"><code>$UserMessage:target:{hash}</code>"),
        ],
    );
    let mut positions: Vec<i64> = Vec::new();
    loop {
        let rows = page.split("<span class=\"seq\">").skip(1);
        let shown: Vec<i64> = rows
            .map(|row| row.split_once('<').unwrap().0.parse().unwrap())
            .collect();
        assert!((1..=100).contains(&shown.len()));
        assert!(positions.last() < shown.first(), "a page is repeated");
        positions.extend(shown);
        match next_page(&page) {
            Some(link) => page = follow(&browser, link),
            None => break,
        }
    }
    assert_eq!(positions, (1..=250).collect::<Vec<_>>());
}

#[test]
fn structured_content_is_rendered_on_the_step_page() {
    let fixture = turn();
    let image = json!({"type": "image", "source":
        {"type": "base64", "media_type": "image/png", "data": PNG}});
    let message = |text: &str| json!([{"type": "text", "text": text}, image]).to_string();
    fixture.step("image", "t", 1, "UserMessage", "request", &message("look"));
    let long = message(&"y".repeat(WINDOW + 1));
    fixture.step("long", "t", 2, "UserMessage", "request", &long);
    fixture.step("answer", "t", 3, "Prose", "response", &message("quoted"));
    let summary = "# The goal\n\n<read-files>\nsrc/a.rs\n</read-files>";
    fixture.step("summary", "t", 4, "CompactionSummary", "request", summary);
    let block = json!({"type": "thinking", "thinking": "", "signature": "abcd"}).to_string();
    fixture.step("opaque", "t", 5, "OpaqueThinking", "response", &block);
    fixture.step("call", "t", 6, "ToolCall", "response", "bash\n{\"a\":1}");
    let browser = fixture.browse();

    let page = browser.page("/steps/image");
    assert_shows(&page, &["<p>look</p>", "src=\"/steps/image/images/1\""]);
    let (head, bytes) = browser.send_bytes("/steps/image/images/1");
    assert!(head.contains("content-type: image/png"), "{head}");
    assert_eq!(bytes, STANDARD.decode(PNG).unwrap());
    assert!(!page.contains("iVBOR") && !page.contains("Next window"));
    assert!(!page.contains("The text is cut."));
    let page = browser.page("/steps/long");
    assert_shows(&page, &["src=\"/steps/long/images/1\"", "The text is cut."]);

    // Images are read only from messages and results.
    let page = browser.page("/steps/answer");
    assert!(page.contains("iVBOR") && !page.contains("<img"));

    let page = browser.page("/steps/summary");
    assert_shows(
        &page,
        &[
            ">The goal</h",
            "Original Markdown and XML",
            "&lt;read-files&gt;",
        ],
    );
    assert_shows(
        &browser.page("/steps/opaque"),
        &[
            "<dt>Signature bytes received</dt><dd>4</dd>",
            "&quot;signature&quot;:&quot;abcd&quot;",
        ],
    );
    fixture
        .db
        .execute_batch(
            "INSERT INTO section SELECT 'sec', 'summary', NULL, 0, 'Summary', content_hash, bytes
             FROM step WHERE step_id = 'summary'",
        )
        .unwrap();
    let page = browser.page("/sections/sec");
    assert_shows(&page, &["<h1>Summary section</h1>", ">The goal</h"]);
    assert_eq!(
        content(&browser.page("/steps/call")),
        "bash\n{&quot;a&quot;:1}"
    );
}

#[test]
fn damaged_missing_and_unknown_content_is_reported() {
    let fixture = turn();
    let block = json!({"type": "thinking", "thinking": "", "signature": "abcd"}).to_string();
    for (seq, (id, kind)) in [("m", "UserMessage"), ("o", "OpaqueThinking")]
        .iter()
        .enumerate()
    {
        fixture.step(
            id,
            "t",
            seq as i64,
            kind,
            "request",
            &format!("{block}{id}"),
        );
    }
    let browser = fixture.browse();
    for id in ["m", "o"] {
        let (hash, path) = blob(&fixture, id);
        std::fs::write(&path, [0xff, 0xfe, 0x00, 0x80]).unwrap();
        for page in [format!("/steps/{id}"), format!("/blobs/{hash}")] {
            let page = browser.page(&page);
            assert!(page.contains("hash mismatch"), "{page}");
            assert_eq!(content(&page), "00000000  ff fe 00 80\n");
        }
        std::fs::remove_file(&path).unwrap();
        let message = format!("the file of blob {hash} is missing");
        assert_status(&browser, &format!("/steps/{id}"), 500, &message);
        assert_status(&browser, &format!("/blobs/{hash}"), 500, &message);
        assert_status(&browser, &format!("/blobs/{hash}/download"), 500, &message);
    }
    // Damaged text is shown in windows, also if a page would need all of it.
    fixture.step("s", "t", 3, "CompactionSummary", "request", "the summary");
    std::fs::write(blob(&fixture, "s").1, "damaged text").unwrap();
    let page = browser.page("/steps/s");
    assert!(page.contains("hash mismatch"), "{page}");
    assert_eq!(content(&page), "damaged text");
    let unknown = "0".repeat(64);
    for path in [
        "/steps/unknown".to_owned(),
        "/sections/unknown".to_owned(),
        format!("/blobs/{unknown}"),
        format!("/blobs/{unknown}/download"),
        "/blobs/..%2F..%2Fstore.db/download".to_owned(),
    ] {
        assert_status(&browser, &path, 404, "not found");
    }
}

#[test]
fn binary_content_is_shown_completely() {
    let fixture = turn();
    let ascii = "a".repeat(WINDOW);
    let part = format!("[{{\"type\": \"text\", \"text\": \"{ascii}\"}}]");
    let contents: [(&str, &str, Vec<u8>); 9] = [
        ("message", "UserMessage", vec![0xff, 0xfe, 0x00, 0x81]),
        ("result", "ToolResult", vec![0xff, 0xfe, 0x00, 0x82]),
        ("summary", "CompactionSummary", vec![0xff, 0xfe, 0x00, 0x83]),
        ("nul", "Prose", b"\0ABC\0\0".to_vec()),
        ("nul-summary", "CompactionSummary", b"\0ABC".to_vec()),
        // A text whose last character crosses into a binary window.
        (
            "text-first",
            "ToolResult",
            [&ascii.as_bytes()[1..], "🙂\0".as_bytes()].concat(),
        ),
        // A byte at a boundary that belongs to no character.
        (
            "boundary",
            "ToolResult",
            [ascii.as_bytes(), b"\x80xyz"].concat(),
        ),
        ("later", "ToolResult", [part.as_bytes(), b"\xff"].concat()),
        // The first window is binary, and a character crosses into the second.
        (
            "crossing",
            "ToolResult",
            [b"\0", &ascii.as_bytes()[2..], "é!".as_bytes()].concat(),
        ),
    ];
    for (seq, (id, kind, bytes)) in contents.iter().enumerate() {
        fixture.step(id, "t", seq as i64, kind, "request", id);
        let store = Store::open(fixture.dir.path()).unwrap();
        let hash = store.put("raw", bytes).unwrap();
        drop(store);
        fixture.set(
            id,
            &format!("content_hash = '{hash}', bytes = {}", bytes.len()),
        );
    }
    let browser = fixture.browse();
    browser.page("/turns/t");
    for (id, _, bytes) in &contents {
        let mut page = browser.page(&format!("/steps/{id}"));
        let mut shown = Vec::new();
        loop {
            assert!(page.contains("hash verified"), "{id}");
            assert!(!page.contains('\0'), "{id}");
            if page.contains("shown as hexadecimal") {
                for line in content(&page).lines() {
                    let bytes = line[8..].split_whitespace();
                    shown.extend(bytes.map(|byte| u8::from_str_radix(byte, 16).unwrap()));
                }
            } else {
                shown.extend(content(&page).replace("&quot;", "\"").bytes());
            }
            let Some(link) = next_window(&page) else {
                break;
            };
            assert!(shown.len() < bytes.len(), "{id}: a window follows the end");
            page = follow(&browser, link);
        }
        assert!(shown == *bytes, "{id}: {} of {}", shown.len(), bytes.len());
    }
}

#[test]
fn a_long_compaction_summary_is_complete() {
    let fixture = turn();
    let words = "word ".repeat(40_000);
    let summary =
        format!("# The goal\n\n{words}\n\n<read-files>\nsrc/a.rs\n</read-files>\n\nTHE_END");
    fixture.step("summary", "t", 1, "CompactionSummary", "request", &summary);
    let page = fixture.browse_page("/steps/summary");
    assert_in_order(
        &page,
        &[
            "200055 bytes · hash verified"
                .replace("200055", &summary.len().to_string())
                .as_str(),
            "<p>THE_END</p>",
            "Read files · 1 path",
            "Original Markdown and XML",
            "&lt;/read-files&gt;\n\nTHE_END</pre>",
        ],
    );
    assert!(!page.contains("Next window"));
}
