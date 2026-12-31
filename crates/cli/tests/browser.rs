#![cfg(unix)]

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use rusqlite::{Connection, params};
use serde_json::json;
use tempfile::{TempDir, tempdir};
use threadline_store::Store;

#[allow(dead_code)]
mod common;
use common::{assert_error, cli};
#[allow(dead_code)]
#[path = "common/proxy.rs"]
mod proxy;

struct Browser {
    child: Child,
    address: String,
}

impl Browser {
    fn start(root: &Path) -> Self {
        Self::start_at(root, "127.0.0.1:0")
    }

    fn start_at(root: &Path, address: &str) -> Self {
        let mut child = Command::new(proxy::BIN)
            .arg("--store")
            .arg(root)
            .args(["browse", "--addr", address])
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut line = String::new();
        BufReader::new(child.stderr.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let address = line
            .trim()
            .strip_prefix("captured-data browser: http://")
            .unwrap_or_else(|| panic!("{line}"))
            .to_owned();
        Self { child, address }
    }

    /// Returns the status and headers, and the body.
    fn send(&self, method: &str, path: &str, host: &str) -> (String, String) {
        let mut socket = TcpStream::connect(&self.address).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        write!(
            socket,
            "{method} {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n"
        )
        .unwrap();
        let mut response = String::new();
        socket.read_to_string(&mut response).unwrap();
        let (head, body) = response.split_once("\r\n\r\n").unwrap();
        (head.to_lowercase(), body.to_owned())
    }

    fn page(&self, path: &str) -> String {
        let (head, body) = self.send("GET", path, &self.address);
        assert!(head.starts_with("http/1.1 200"), "{path}: {head}\n{body}");
        body
    }
}

impl Drop for Browser {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct Fixture {
    dir: TempDir,
    db: Connection,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempdir().unwrap();
        drop(Store::open(dir.path()).unwrap());
        let db = Connection::open(dir.path().join("store.db")).unwrap();
        Self { dir, db }
    }

    fn browse(&self) -> Browser {
        Browser::start(self.dir.path())
    }

    fn browse_page(&self, path: &str) -> String {
        self.browse().page(path)
    }

    fn session(&self, id: &str, started: i64) {
        self.db
            .execute(
                "INSERT INTO session(session_id, started_ts_us, last_ts_us) VALUES (?1, ?2, ?2)",
                params![id, started],
            )
            .unwrap();
    }

    fn group(&self, session: &str, group: &str, account: &str, role: &str) {
        self.db
            .execute(
                "UPDATE session SET group_session_id = ?2, group_account_uuid = ?3,
                                    harness_role = ?4
                 WHERE session_id = ?1",
                [session, group, account, role],
            )
            .unwrap();
    }

    fn turn(&self, id: &str, session: &str, seq: i64, kind: &str, status: &str, started: i64) {
        self.db
            .execute(
                "INSERT INTO turn(turn_id, session_id, seq, kind, status, started_ts_us)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![id, session, seq, kind, status, started],
            )
            .unwrap();
    }

    /// A step whose exchange has the same ID, so it is a request or a response of its own.
    fn step(&self, id: &str, turn: &str, seq: i64, kind: &str, direction: &str, text: &str) {
        let hash = Store::open(self.dir.path())
            .unwrap()
            .put("text", text.as_bytes())
            .unwrap();
        self.db
            .execute(
                "INSERT INTO step(step_id, turn_id, session_id, seq, kind, direction, provenance,
                                  content_hash, ts_us, exchange_id)
                 SELECT ?1, turn_id, session_id, ?3, ?4, ?5, 'observed', ?6, started_ts_us + ?3, ?1
                 FROM turn WHERE turn_id = ?2",
                params![id, turn, seq, kind, direction, hash],
            )
            .unwrap();
    }

    fn answer(&self, id: &str, turn: &str, seq: i64, model: Option<&str>) {
        self.step(id, turn, seq, "Prose", "response", "answer");
        self.db
            .execute(
                "UPDATE step SET served_model = ?2 WHERE step_id = ?1",
                params![id, model],
            )
            .unwrap();
    }

    /// A completed work turn that opens with a question and gets one answer.
    fn work(&self, id: &str, session: &str, seq: i64, question: &str, model: Option<&str>) {
        self.turn(id, session, seq, "work", "completed", seq);
        self.step(
            &format!("{id}-q"),
            id,
            0,
            "UserMessage",
            "request",
            question,
        );
        self.answer(&format!("{id}-a"), id, 1, model);
    }

    fn set(&self, step: &str, columns: &str) {
        let sql = format!("UPDATE step SET {columns} WHERE step_id = ?1");
        assert_eq!(self.db.execute(&sql, [step]).unwrap(), 1);
    }
}

fn row(page: &str, session: &str) -> String {
    page.split("<li class=\"row-card\">")
        .find(|row| row.contains(&format!("class=\"row-title\" href=\"/sessions/{session}\"")))
        .unwrap_or_else(|| panic!("no row for {session}: {page}"))
        .to_owned()
}

fn row_titles(page: &str) -> Vec<&str> {
    page.split("class=\"row-title\"")
        .skip(1)
        .map(|rest| {
            let (_, title) = rest.split_once('>').unwrap();
            title.split_once('<').unwrap().0
        })
        .collect()
}

fn next_page(page: &str) -> Option<&str> {
    let (_, link) = page.split_once("rel=\"next\" href=\"")?;
    Some(link.split_once('"').unwrap().0)
}

/// Follow a link as a client would, with its HTML entities decoded.
fn follow(browser: &Browser, link: &str) -> String {
    browser.page(&link.replace("&amp;", "&"))
}

/// Without the log and index that SQLite keeps beside the database for readers.
fn files(directory: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    let mut found = Vec::new();
    for entry in fs::read_dir(directory).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(files(&path));
        } else if !path.to_string_lossy().contains("store.db-") {
            found.push((path.clone(), fs::read(&path).unwrap()));
        }
    }
    found.sort();
    found
}

/// Sends a request through a recording proxy and answers it.
async fn exchange(
    address: std::net::SocketAddr,
    origin: &tokio::net::TcpListener,
    path: &str,
    request: &str,
    answer: &str,
) -> anyhow::Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let wire = format!(
        "POST {path} HTTP/1.1\r\nHost: local\r\nContent-Type: application/json\r\n\
         Authorization: Bearer RECORDED_CREDENTIAL\r\nContent-Length: {}\r\n\
         Connection: close\r\n\r\n{request}",
        request.len()
    );
    let mut client = proxy::request_at(address, wire.as_bytes()).await?;
    let mut upstream = proxy::peer(origin).await?;
    let mut body = vec![0; request.len()];
    upstream.read_exact(&mut body).await?;
    let reply = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\
         Connection: close\r\n\r\n{answer}",
        answer.len()
    );
    upstream.write_all(reply.as_bytes()).await?;
    let mut received = Vec::new();
    client.read_to_end(&mut received).await?;
    assert!(received.ends_with(answer.as_bytes()));
    Ok(())
}

#[tokio::test]
async fn a_recorded_conversation_with_both_providers_is_shown_without_writes() -> anyhow::Result<()>
{
    let dir = tempdir()?;
    let origin = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", origin.local_addr()?);
    let routes = [("openai", url.clone()), ("anthropic", url)];
    let proxy = proxy::Proxy::record_protocols(dir.path(), &routes, false, None).await?;
    let question = "<script>alert(1)</script> & the question";
    let request = json!({"model": "m", "messages": [{"role": "user", "content": question}]});
    let answer = json!({
        "id": "r1", "model": "openai-served",
        "choices": [{"message": {"content": "hi"}, "finish_reason": "stop"}],
        "usage": {"prompt_tokens": 1000, "completion_tokens": 3, "total_tokens": 1003,
                  "prompt_tokens_details": {"cached_tokens": 900}}
    });
    let path = "/v1/chat/completions";
    let (request, answer) = (request.to_string(), answer.to_string());
    exchange(proxy.addresses[0], &origin, path, &request, &answer).await?;
    let request = json!({"model": "m", "max_tokens": 9, "messages": [
        {"role": "user", "content": question},
        {"role": "assistant", "content": "hi"},
        {"role": "user", "content": "and more?"}
    ]});
    let answer = json!({
        "id": "r2", "type": "message", "role": "assistant", "model": "anthropic-served",
        "content": [{"type": "text", "text": "more"}], "stop_reason": "end_turn",
        "usage": {"input_tokens": 100, "cache_read_input_tokens": 900,
                  "cache_creation_input_tokens": 0, "output_tokens": 7}
    });
    let (request, answer) = (request.to_string(), answer.to_string());
    exchange(
        proxy.addresses[1],
        &origin,
        "/v1/messages",
        &request,
        &answer,
    )
    .await?;
    proxy.stop().await?;

    let before = files(dir.path());
    let browser = Browser::start(dir.path());
    let overview = browser.page("/");
    let id: String =
        proxy::db(dir.path())?.query_row("SELECT session_id FROM session", [], |row| row.get(0))?;
    let sessions = browser.page("/sessions");
    let session = browser.page(&format!("/sessions/{id}"));
    for expected in ["Store overview", "Read-only capture", "Recent sessions"] {
        assert!(overview.contains(expected), "{expected}: {overview}");
    }
    let escaped = "&lt;script&gt;alert(1)&lt;/script&gt; &amp; the question";
    for page in [&overview, &sessions] {
        let row = row(page, &id);
        assert!(
            row.contains(&format!("<span>First user message</span>{escaped}")),
            "{row}"
        );
        assert!(
            row.contains("<span>Last user message</span>and more?"),
            "{row}"
        );
        assert!(row.contains("2 turns"), "{row}");
        assert!(row.contains("2,010 tokens · 90.0% input cached"), "{row}");
    }
    assert_eq!(row_titles(&session), [escaped, "and more?"]);
    for expected in [
        "title=\"Work: a turn opened by a live user message\"",
        "<dt>Input</dt><dd>2,000</dd>",
        "<dt>Cached input (read)</dt><dd>1,800 (90.0%)</dd>",
        "<dt>Uncached input</dt><dd>200</dd>",
        "Token-weighted across 2 provider responses.",
        "<dt>anthropic-served</dt><dd>1 response</dd>",
        "<dt>openai-served</dt><dd>1 response</dd>",
    ] {
        assert!(session.contains(expected), "{expected}: {session}");
    }
    for page in [overview, sessions, session] {
        assert!(!page.contains("RECORDED_CREDENTIAL"));
        assert!(!page.contains("<script>"));
    }
    drop(browser);
    assert_eq!(files(dir.path()), before);
    Ok(())
}

#[test]
fn only_local_reading_requests_are_answered() {
    let fixture = Fixture::new();
    let browser = fixture.browse();
    let port = browser.address.rsplit(':').next().unwrap();
    for host in [&format!("localhost:{port}"), &format!("[::1]:{port}")] {
        let (head, _) = browser.send("GET", "/", host);
        assert!(head.starts_with("http/1.1 200"), "{host}: {head}");
        assert!(head.contains("\r\ncache-control: no-store"), "{head}");
    }
    let (head, body) = browser.send("HEAD", "/", &browser.address);
    assert!(head.starts_with("http/1.1 200"), "{head}");
    assert!(body.is_empty());
    let other_port = format!("127.0.0.1:{}", port.parse::<u16>().unwrap() ^ 1);
    for (method, path, host, status) in [
        ("POST", "/", &browser.address, 405),
        ("DELETE", "/sessions", &browser.address, 405),
        ("GET", "/", &"captured.example".to_owned(), 400),
        ("GET", "/", &format!("127.0.0.1.example:{port}"), 400),
        ("GET", "/", &other_port, 400),
        ("GET", "/unknown", &browser.address, 404),
        ("GET", "/sessions/unknown", &browser.address, 404),
        ("GET", "/assets/browser.css", &browser.address, 200),
        ("GET", "/assets/browser.js", &browser.address, 200),
    ] {
        let (head, _) = browser.send(method, path, host);
        assert!(
            head.starts_with(&format!("http/1.1 {status}")),
            "{method} {path} {host}: {head}"
        );
        for header in [
            "content-security-policy: default-src 'self'",
            "frame-ancestors 'none'",
            "x-content-type-options: nosniff",
            "referrer-policy: no-referrer",
            "cross-origin-resource-policy: same-origin",
        ] {
            assert!(head.contains(header), "{method} {path} {host}: {head}");
        }
        assert!(!head.contains("access-control-allow-origin"));
    }
}

// Other systems assign only 127.0.0.1 to the loopback interface.
#[cfg(target_os = "linux")]
#[test]
fn another_loopback_address_serves_its_printed_url() {
    let fixture = Fixture::new();
    let browser = Browser::start_at(fixture.dir.path(), "127.0.0.2:0");
    assert!(browser.address.starts_with("127.0.0.2:"));
    assert!(browser.page("/").contains("Store overview"));
    let port = browser.address.rsplit(':').next().unwrap();
    let (head, _) = browser.send("GET", "/", &format!("127.0.0.3:{port}"));
    assert!(head.starts_with("http/1.1 400"), "{head}");
}

#[test]
fn invalid_addresses_and_unreadable_stores_are_reported_before_listening() {
    let dir = tempdir().unwrap();
    let missing = dir.path().join("missing");
    for address in ["0.0.0.0:0", "192.0.2.1:80", "[::]:0"] {
        let output = cli(&missing, &["browse", "--addr", address]);
        assert_error(output, 2, "only listens on loopback addresses");
    }
    assert_error(
        cli(&missing, &["browse", "--addr", "127.0.0.1"]),
        2,
        "expected HOST:PORT",
    );
    assert_error(cli(&missing, &["browse"]), 1, "store.db");
    assert!(!missing.exists());
    let output = Command::new(proxy::BIN).arg("browse").output().unwrap();
    assert_error(output, 2, "--store <DIR>");

    let fixture = Fixture::new();
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = occupied.local_addr().unwrap().to_string();
    let browse = || cli(fixture.dir.path(), &["browse", "--addr", &address]);
    assert_error(browse(), 1, "bind browser listener");
    fixture
        .db
        .execute(
            "UPDATE meta SET value = '10' WHERE key = 'schema_version'",
            [],
        )
        .unwrap();
    assert_error(browse(), 1, "unsupported Threadline schema 10");
}

#[test]
fn ctrl_c_stops_the_browser_beside_an_open_connection() {
    let fixture = Fixture::new();
    let mut browser = fixture.browse();
    let _open = TcpStream::connect(&browser.address).unwrap();
    let id = browser.child.id().to_string();
    let sent = Command::new("kill").args(["-INT", &id]).status().unwrap();
    assert!(sent.success());
    assert!(browser.child.wait().unwrap().success());
}

#[test]
fn an_empty_store_has_an_overview_and_no_sessions() {
    let page = Fixture::new().browse_page("/");
    for expected in [
        "<dt>Stored sessions</dt><dd>0</dd>",
        "<dt>Events</dt><dd>0</dd>",
        "No provider usage reported.",
        "No responses with a served-model identity captured.",
        "No sessions captured.",
    ] {
        assert!(page.contains(expected), "{expected}: {page}");
    }
}

#[test]
fn models_are_counted_for_the_store_and_each_session() {
    let fixture = Fixture::new();
    fixture.session("one", 1);
    fixture.session("two", 2);
    // Both sessions run at the same time, and two responses share an ID.
    fixture.work("t1", "one", 1, "first", Some("model-a"));
    fixture.work("t2", "one", 2, "second", Some("model-a"));
    fixture.work("t3", "two", 1, "other", Some("model-b"));
    fixture.set("t1-a", "response_id = 'same'");
    fixture.set("t2-a", "response_id = 'same'");

    let browser = fixture.browse();
    let (a, b) = (
        "<dt>model-a</dt><dd>2 responses</dd>",
        "<dt>model-b</dt><dd>1 response</dd>",
    );
    let overview = browser.page("/");
    assert!(overview.contains(a) && overview.contains(b), "{overview}");
    let one = browser.page("/sessions/one");
    assert!(one.contains(a) && !one.contains("model-b"), "{one}");
    let two = browser.page("/sessions/two");
    assert!(two.contains(b) && !two.contains("model-a"), "{two}");
}

#[test]
fn unreported_counts_are_a_dash_and_the_cached_share_needs_every_response() {
    let fixture = Fixture::new();
    fixture.session("s", 1);
    fixture.work("t1", "s", 1, "first", None);
    fixture.work("t2", "s", 2, "second", None);
    let browser = fixture.browse();
    let row_usage = |expected: &str| {
        let page = browser.page("/sessions");
        assert!(page.contains(expected), "{expected}: {page}");
    };
    row_usage("No provider usage reported");

    let reported = "prompt_tokens = 8000, cached_tokens = 7000, completion_tokens = 3,
                    total_tokens = 8003";
    fixture.set("t1-a", reported);
    for (second, row, cached, uncached) in [
        (
            "total_tokens = 5",
            "8,008 tokens · 87.5% input cached",
            "7,000 (87.5%)",
            "1,000",
        ),
        (
            "prompt_tokens = 2000, cached_tokens = 0",
            "8,008 tokens · 70.0% input cached",
            "7,000 (70.0%)",
            "3,000",
        ),
        (
            "cached_tokens = NULL",
            "8,008 tokens · input cached —",
            "7,000 (—)",
            "—",
        ),
        (
            "prompt_tokens = NULL, cached_tokens = 10",
            "8,008 tokens · input cached —",
            "7,010 (—)",
            "—",
        ),
    ] {
        fixture.set("t2-a", second);
        let page = browser.page("/sessions/s");
        for expected in [
            format!("<dt>Cached input (read)</dt><dd>{cached}</dd>"),
            format!("<dt>Uncached input</dt><dd>{uncached}</dd>"),
        ] {
            assert!(page.contains(&expected), "{second}: {expected}: {page}");
        }
        row_usage(row);
    }

    fixture.set(
        "t2-a",
        "prompt_tokens = NULL, cached_tokens = NULL, total_tokens = NULL",
    );
    fixture.set(
        "t1-a",
        "prompt_tokens = 0, cached_tokens = 0, completion_tokens = 3, total_tokens = 3",
    );
    row_usage("3 tokens · input cached —");
    let page = browser.page("/sessions/s");
    assert!(page.contains("<dd>0 (—)</dd>"), "{page}");
    assert!(page.contains("<dt>Uncached input</dt><dd>0</dd>"), "{page}");

    fixture.set(
        "t1-a",
        "prompt_tokens = NULL, cached_tokens = NULL, completion_tokens = 3, total_tokens = NULL",
    );
    row_usage("— tokens · input cached —");
    let page = browser.page("/sessions/s");
    assert!(page.contains("<dt>Input</dt><dd>—</dd>"), "{page}");
    assert!(page.contains("<dd>— (—)</dd>"), "{page}");
    assert!(page.contains("<dt>Output</dt><dd>3</dd>"), "{page}");
}

#[test]
fn session_rows_show_models_and_the_first_and_last_messages() {
    let fixture = Fixture::new();
    for (start, id) in ["named", "unnamed", "repeated"].iter().enumerate() {
        fixture.session(id, start as i64);
    }
    fixture.work("n1", "named", 1, "first", Some("model-a"));
    fixture.work("n2", "named", 2, "second", Some("model-b"));
    fixture.work("n3", "named", 3, "third\n  line", Some("model-b"));
    // Messages outside work turns are not the user's.
    fixture.turn("n4", "named", 4, "side", "completed", 4);
    fixture.step("n4-q", "n4", 0, "UserMessage", "request", "a suggestion");
    fixture.work("u1", "unnamed", 1, "only message", None);
    fixture.work("r1", "repeated", 1, "again", None);
    fixture.work("r2", "repeated", 2, "again", None);

    let browser = fixture.browse();
    for path in ["/", "/sessions"] {
        let page = browser.page(path);
        let named = row(&page, "named");
        let positions: Vec<_> = [
            "title=\"2 provider responses\">model-b × 2</span>",
            "title=\"1 provider response\">model-a × 1</span>",
            "<span>First user message</span>first<",
            "<span>Last user message</span>third line<",
        ]
        .iter()
        .map(|text| {
            named
                .find(text)
                .unwrap_or_else(|| panic!("{text}: {named}"))
        })
        .collect();
        assert!(positions.is_sorted(), "{named}");

        let unnamed = row(&page, "unnamed");
        assert!(!unnamed.contains("model-badge"), "{unnamed}");
        assert!(unnamed.contains("<span>First user message</span>only message"));
        assert!(!unnamed.contains("Last user message"), "{unnamed}");
        let repeated = row(&page, "repeated");
        assert!(repeated.contains("<span>First user message</span>again"));
        assert!(repeated.contains("<span>Last user message</span>again"));
    }
}

#[test]
fn titles_name_attachments_without_their_data() {
    let fixture = Fixture::new();
    let text = |cached: bool| {
        let mut part = json!({"type": "text", "text": "look"});
        if cached {
            part["cache_control"] = json!({"type": "ephemeral"});
        }
        part
    };
    let openai = json!({"type": "image_url", "image_url": {"url": "data:image/png;base64,QUFB"}});
    let anthropic = json!({"type": "image", "source": {"type": "base64", "data": "QUFB"}});
    let cases = [
        ("text", json!([text(false), openai]), "look [image_url]"),
        ("cached", json!([text(true), openai]), "look [image_url]"),
        ("openai", json!([openai]), "[image_url]"),
        ("anthropic", json!([anthropic]), "[image]"),
    ];
    for (start, (id, content, _)) in cases.iter().enumerate() {
        fixture.session(id, start as i64);
        let turn = format!("{id}-turn");
        fixture.work(&turn, id, 1, &content.to_string(), None);
    }
    let browser = fixture.browse();
    for path in ["/", "/sessions"] {
        let page = browser.page(path);
        assert!(!page.contains("QUFB"), "{page}");
        for (id, _, title) in &cases {
            let message = format!("<span>First user message</span>{title}<");
            assert!(row(&page, id).contains(&message), "{id}: {page}");
        }
    }
    for (id, _, title) in &cases {
        let page = browser.page(&format!("/sessions/{id}"));
        assert_eq!(row_titles(&page), [*title]);
    }
}

#[test]
fn a_title_is_cut_after_240_characters_and_left_out_above_32_mib() {
    let fixture = Fixture::new();
    let limit = 32 * 1024 * 1024;
    let cut = format!("{}…", "x".repeat(240));
    let cases = [
        ("exact", 240, Some(&cut[..240])),
        ("cut", 241, Some(cut.as_str())),
        ("longest", limit, Some(cut.as_str())),
        ("too-long", limit + 1, None),
    ];
    for (start, (id, length, _)) in cases.iter().enumerate() {
        fixture.session(id, start as i64);
        let turn = format!("{id}-turn");
        fixture.work(&turn, id, 1, &"x".repeat(*length), None);
    }
    let browser = fixture.browse();
    let list = browser.page("/sessions");
    for (id, _, title) in cases {
        let row = row(&list, id);
        match title {
            Some(title) => assert!(row.contains(&format!("</span>{title}<")), "{id}"),
            None => assert!(!row.contains("First user message"), "{id}"),
        }
        let page = browser.page(&format!("/sessions/{id}"));
        assert_eq!(row_titles(&page), [title.unwrap_or("work turn 1")]);
    }
}

#[test]
fn a_damaged_message_leaves_its_title_out() {
    let fixture = Fixture::new();
    fixture.session("s", 1);
    fixture.work("t", "s", 1, "the question", None);
    for (path, _) in files(&fixture.dir.path().join("blobs")) {
        fs::write(path, "damaged").unwrap();
    }
    let browser = fixture.browse();
    assert!(!row(&browser.page("/sessions"), "s").contains("First user message"));
    assert_eq!(row_titles(&browser.page("/sessions/s")), ["work turn 1"]);
}

#[test]
fn a_main_session_shows_the_turns_of_its_group() {
    let fixture = Fixture::new();
    for (start, id) in ["main", "sub", "later", "other"].iter().enumerate() {
        fixture.session(id, start as i64);
    }
    fixture.work("m1", "main", 1, "main first", Some("m"));
    fixture.work("s1", "sub", 2, "subagent work", Some("m"));
    fixture.work("l1", "later", 3, "later main work", Some("m"));
    fixture.work("m2", "main", 4, "main second", Some("m"));
    fixture.work("o1", "other", 1, "other group work", Some("m"));
    for (id, role) in [("main", "main"), ("sub", "subagent"), ("later", "main")] {
        fixture.group(id, "claude", "account", role);
    }
    fixture.group("other", "claude", "another account", "main");

    let browser = fixture.browse();
    let list = browser.page("/sessions");
    assert_eq!(row_titles(&list), ["Session other", "Session main"]);
    let main = row(&list, "main");
    for expected in [
        "4 turns · 1 subagent ·",
        "m × 4",
        "href=\"/sessions/sub\" title=\"subagent\">subagent sub<",
        "href=\"/sessions/later\" title=\"main\">main later<",
    ] {
        assert!(main.contains(expected), "{expected}: {main}");
    }

    let page = browser.page("/sessions/main");
    assert_eq!(
        row_titles(&page),
        [
            "main first",
            "subagent work",
            "later main work",
            "main second"
        ]
    );
    for expected in [
        "<dt>m</dt><dd>4 responses</dd>",
        "href=\"/sessions/sub\" title=\"Claude Code subagent or helper session sub\">Subagent</a>",
        "href=\"/sessions/later\" title=\"Related main session later\">Related main</a>",
        "Usage and turns include 3 correlated sessions",
    ] {
        assert!(page.contains(expected), "{expected}: {page}");
    }

    assert!(!page.contains("Its main session is"), "{page}");

    // Any other session shows only itself and links to the earliest main session.
    for (id, title) in [("sub", "subagent work"), ("later", "later main work")] {
        let page = browser.page(&format!("/sessions/{id}"));
        assert_eq!(row_titles(&page), [title]);
        assert!(page.contains("<dt>m</dt><dd>1 response</dd>"), "{page}");
        assert!(
            page.contains("Its main session is <a href=\"/sessions/main\">"),
            "{page}"
        );
    }
}

#[test]
fn session_pages_count_groups_and_list_subagents_without_a_main_session() {
    let fixture = Fixture::new();
    // Equal starts leave the order at the page boundary to the ID.
    let ids: Vec<_> = (0..51).rev().map(|n| format!("s-{n:02}")).collect();
    for id in &ids {
        fixture.session(id, 100);
    }
    fixture.session("helper", 200);
    fixture.group("s-01", "shared", "account", "main");
    fixture.group("helper", "shared", "account", "subagent");
    fixture.group("s-00", "shared", "other", "subagent");
    fixture.work("orphan", "s-00", 1, "orphan work", None);

    let browser = fixture.browse();
    let titles: Vec<_> = ids.iter().map(|id| format!("Session {id}")).collect();
    let first = browser.page("/sessions");
    assert_eq!(row_titles(&first), titles[..50]);
    assert!(first.contains("href=\"/sessions/helper\""));
    let last = follow(&browser, next_page(&first).unwrap());
    assert_eq!(row_titles(&last), titles[50..]);
    assert!(!last.contains("href=\"/sessions/helper\""));
    assert_eq!(next_page(&last), None);

    let orphan = browser.page("/sessions/s-00");
    assert_eq!(row_titles(&orphan), ["orphan work"]);
    assert!(!orphan.contains("href=\"/sessions/s-01\""));
}

#[test]
fn turn_pages_keep_order_and_filters_with_equal_starts() {
    let fixture = Fixture::new();
    fixture.session("main", 100);
    fixture.session("sub", 100);
    fixture.group("main", "shared", "account", "main");
    let mut all = Vec::new();
    let mut matching = Vec::new();
    for n in 0..123 {
        let session = if n % 2 == 0 { "main" } else { "sub" };
        let kind = if n % 5 == 0 { "side" } else { "work" };
        let status = if n % 7 == 0 {
            "terminated"
        } else {
            "completed"
        };
        fixture.turn(&format!("t-{n:03}"), session, n, kind, status, 100 + n / 20);
        let title = format!("{kind} turn {n}");
        if kind == "work" && status == "completed" {
            matching.push(title.clone());
        }
        all.push(title);
    }
    let browser = fixture.browse();
    let read_all = |session: &str, query: &str| {
        let mut titles: Vec<String> = Vec::new();
        let mut page = browser.page(&format!("/sessions/{session}{query}"));
        loop {
            let found = row_titles(&page);
            assert!(found.len() == 50 || next_page(&page).is_none());
            titles.extend(found.iter().map(|title| title.to_string()));
            match next_page(&page) {
                Some(link) => page = follow(&browser, link),
                None => return titles,
            }
        }
    };
    let of = |parity: usize| -> Vec<_> { all.iter().skip(parity).step_by(2).cloned().collect() };
    assert_eq!(read_all("main", ""), of(0));
    assert_eq!(read_all("sub", ""), of(1));

    // A subagent that appears between two pages joins the later one.
    let first = browser.page("/sessions/main");
    assert_eq!(row_titles(&first).last(), Some(&"work turn 98"));
    fixture.group("sub", "shared", "account", "subagent");
    let rest = follow(&browser, next_page(&first).unwrap());
    assert_eq!(row_titles(&rest), all[99..]);

    assert_eq!(read_all("main", ""), all);
    assert_eq!(read_all("main", "?kind=work&status=completed"), matching);
    let page = browser.page("/sessions/main?kind=history");
    assert!(page.contains("No turns match these filters."), "{page}");
    assert!(
        page.contains("<option value=\"history\" selected>"),
        "{page}"
    );
}

#[test]
fn history_and_side_turns_are_named_by_their_kind() {
    let fixture = Fixture::new();
    fixture.session("s", 1);
    fixture.turn("h", "s", 0, "history", "completed", 1);
    fixture.step("h-q", "h", 0, "UserMessage", "request", "an earlier prompt");
    fixture.turn("side", "s", 1, "side", "completed", 2);
    fixture.turn("c", "s", 2, "compaction", "completed", 3);
    fixture.step("c-q", "c", 0, "CompactionSummary", "request", "the summary");
    let page = fixture.browse_page("/sessions/s");
    assert_eq!(
        row_titles(&page),
        ["history turn 0", "side turn 1", "the summary"]
    );
    assert!(!page.contains("an earlier prompt"));
    for title in [
        "History: reconstructed earlier steps, not a live work turn",
        "Side: a harness prompt suggestion or recap that branches off the conversation",
        "Compaction: harness-generated conversation summary work",
    ] {
        assert!(page.contains(&format!("title=\"{title}\"")), "{page}");
    }
}
