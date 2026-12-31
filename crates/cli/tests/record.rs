#![cfg(unix)]

use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use anyhow::{Result, ensure};
use rusqlite::Connection;
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::Command;
use tokio::time::{sleep, timeout};

mod common;
#[path = "../../../tests/encoding.rs"]
mod encoding;
#[path = "common/proxy.rs"]
mod proxy;
#[path = "common/record.rs"]
mod recorder;
#[path = "record/routes.rs"]
mod routes;
#[path = "record/supervision.rs"]
mod supervision;

use common::{assert_error, cli, stdout};
use proxy::*;
use recorder::{count, record, record_routes};

const CHAT: &str = "/v1/chat/completions";
const PROMPT: &[u8] =
    br#"{"messages":[{"role":"user","content":"hello"}],"prompt_cache_key":"client"}"#;
const ANSWER: &[u8] = br#"{"choices":[{"message":{"content":"done"},"finish_reason":"stop"}]}"#;

// The client can receive the last byte before the writer commits the exchange.
async fn wait_for(root: &Path, kind: &str, expected: i64) -> Result<()> {
    let db = db(root)?;
    let mut query = db.prepare(
        "SELECT count(*) FROM parsed_change, json_each(inputs_json) AS input
         WHERE json_extract(input.value, '$.kind')=?1",
    )?;
    loop {
        let found = query.query_row([kind], |r| r.get::<_, i64>(0))?;
        if found >= expected {
            assert_eq!(found, expected, "{kind}");
            return Ok(());
        }
        sleep(Duration::from_millis(5)).await;
    }
}

async fn send_request(
    address: SocketAddr,
    method: &str,
    path: &str,
    media: &str,
    body: &[u8],
) -> Result<BufReader<TcpStream>> {
    let mut wire = format!(
        "{method} {path} HTTP/1.1\r\nHost: local\r\nContent-Type: {media}\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    wire.extend(body);
    request_at(address, &wire).await
}

async fn request(
    address: SocketAddr,
    origin: &TcpListener,
    method: &str,
    path: &str,
    media: &str,
    body: &[u8],
) -> Result<(BufReader<TcpStream>, TcpStream)> {
    let client = send_request(address, method, path, media, body).await?;
    let mut upstream = BufReader::new(origin.accept().await?.0);
    let head = headers(&mut upstream).await?;
    assert!(
        head.starts_with(&format!("{method} {path} HTTP/1.1\r\n")),
        "{head}"
    );
    let mut forwarded = vec![0; body.len()];
    upstream.read_exact(&mut forwarded).await?;
    assert_eq!(forwarded, body);
    Ok((client, upstream.into_inner()))
}

async fn reply(
    (mut client, mut upstream): (BufReader<TcpStream>, TcpStream),
    body: &[u8],
) -> Result<()> {
    let head = format!(
        "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    upstream.write_all(head.as_bytes()).await?;
    upstream.write_all(body).await?;
    assert!(headers(&mut client).await?.starts_with("HTTP/1.1 200"));
    let mut received = Vec::new();
    client.read_to_end(&mut received).await?;
    assert_eq!(received, body);
    Ok(())
}

async fn chat_request(
    address: SocketAddr,
    origin: &TcpListener,
    path: &str,
    body: &[u8],
) -> Result<(BufReader<TcpStream>, TcpStream)> {
    request(address, origin, "POST", path, "application/json", body).await
}

async fn chat(proxy: &Proxy, origin: &TcpListener, body: &[u8], answer: &[u8]) -> Result<()> {
    let sockets = chat_request(proxy.addresses[0], origin, CHAT, body).await?;
    reply(sockets, answer).await
}

fn read_turn(root: &Path) -> Result<()> {
    let read = |args: &[&str]| String::from_utf8(stdout(cli(root, args)));
    let turns = read(&["turn", "list", "--kind", "work"])?;
    assert_eq!(turns.lines().count(), 1);
    let fields: Vec<_> = turns.trim().split('\t').collect();
    assert_eq!(&fields[3..], ["work", "completed"]);
    let sessions = read(&["session", "list"])?;
    let session: Vec<_> = sessions.trim().split('\t').collect();
    assert_eq!(session[0], fields[1]);
    assert!(session[1].parse::<i64>()? < session[2].parse()?);
    let all = read(&["turn", "list", "--session-id", session[0]])?;
    assert_eq!(all.lines().count().to_string(), session[3]);
    assert!(all.contains(&turns));
    let found = read(&["step", "search", "read", "--session-id", session[0]])?;
    let found: Vec<Vec<_>> = found.lines().map(|l| l.split('\t').collect()).collect();
    assert_eq!(found.len(), 2);
    assert_eq!(&found[0][1..], [fields[0], "response", "read\\n{}"]);
    assert_eq!(&found[1][1..], [fields[0], "request", "read"]);
    assert_eq!(read(&["step", "content", found[0][0]])?, "read\n{}");
    let rows = |name: &str| -> Result<Vec<Vec<String>>> {
        let text = read(&["turn", name, "--turn-id", fields[0]])?;
        Ok(text
            .lines()
            .map(|line| line.split('\t').map(str::to_owned).collect())
            .collect())
    };
    let steps = rows("steps")?;
    let kinds: Vec<_> = steps.iter().map(|row| row[1].as_str()).collect();
    assert_eq!(
        kinds,
        [
            "UserContext",
            "UserMessage",
            "Prose",
            "ToolCall",
            "ToolResult",
            "Prose"
        ]
    );
    for (row, expected) in steps[1..]
        .iter()
        .zip(["read", "checking", "read\n{}", "ok", "done"])
    {
        assert_eq!(read(&["step", "content", &row[2]])?, expected);
    }
    let stats = read(&["session", "stats", "--session-id", session[0]])?;
    for line in [
        "tool calls\t1",
        "tool results\t1",
        "responses\t2",
        "responses without usage\t1",
        "total tokens\t9",
        "model responses\tlocal\t1",
    ] {
        assert!(stats.lines().any(|found| found == line), "{line}: {stats}");
    }
    assert!(read(&["store", "stats"])?.ends_with(&stats));
    let shown = read(&["turn", "show", "--turn-id", fields[0]])?;
    let parts: Vec<_> = shown.split("\n\n").collect();
    assert_eq!(
        &parts[1..],
        [
            "request  model -  retry count -  user agent -\n  0 UserContext  -\n    \
             SystemPrompt  guide\n  1 UserMessage  read",
            "response -  model local  finish reason tool_calls\n\
             tokens  prompt -  completion -  total 9  reasoning -  cached -  cache write -\n  \
             2 Prose  checking\n  3 ToolCall  read()",
            "request  model -  retry count -  user agent -\n  4 ToolResult  ok",
            "response -  model -  finish reason stop\n\
             tokens  prompt -  completion -  total -  reasoning -  cached -  cache write -\n  \
             5 Prose  done",
            "turn tokens  prompt -  completion -  total 9  reasoning -  cached -  cache write -\n",
        ]
    );
    let context = rows("context")?;
    assert_eq!(context.len(), 1);
    assert_eq!(context[0][3], "recalled");
    assert_eq!(read(&["step", "content", &context[0][2]])?, "earlier");
    let sections = rows("sections")?;
    assert_eq!(sections.len(), 1);
    assert_eq!(sections[0][1], "SystemPrompt");
    assert_eq!(read(&["section", "content", &sections[0][2]])?, "guide");
    Ok(())
}

async fn stream_call(proxy: &Proxy, origin: &TcpListener, body: &[u8]) -> Result<Vec<u8>> {
    let frames = [
        r#"{"choices":[{"delta":{"content":"checking"}}]}"#,
        r#"{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call1","type":"function","function":{"name":"read","arguments":"{}"}}]}}]}"#,
        r#"{"model":"local","choices":[{"delta":{},"finish_reason":"tool_calls"}],"usage":{"total_tokens":9}}"#,
        "[DONE]",
    ];
    let (mut client, mut upstream) = chat_request(proxy.addresses[0], origin, CHAT, body).await?;
    upstream.write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n").await?;
    assert!(headers(&mut client).await?.starts_with("HTTP/1.1 200"));
    let mut stream = Vec::new();
    for data in frames {
        let frame = format!("data: {data}\n\n");
        let wire = format!("{:x}\r\n{frame}\r\n", frame.len());
        upstream.write_all(wire.as_bytes()).await?;
        let mut received = Vec::new();
        while received.len() < frame.len() {
            let chunk = read_chunk(&mut client).await?;
            ensure!(!chunk.is_empty(), "premature end of stream");
            received.extend(chunk);
        }
        assert_eq!(received, frame.as_bytes());
        stream.extend(received);
    }
    upstream.write_all(b"0\r\n\r\n").await?;
    assert!(read_chunk(&mut client).await?.is_empty());
    Ok(stream)
}

#[tokio::test]
async fn an_attached_image_is_shortened_and_a_json_answer_is_kept() -> Result<()> {
    timeout(Duration::from_secs(15), async {
        let dir = tempdir()?;
        let origin = TcpListener::bind("127.0.0.1:0").await?;
        let proxy = record(dir.path(), &origin, false).await?;
        let request =
            br#"{"messages":[{"role":"user","content":[{"type":"text","text":"what is it?"},
            {"type":"image_url","image_url":{"url":"data:image/png;base64,AA=="}}]}]}"#;
        let text =
            r#"[{"type":"text","text":"fox","source":"a.png"},{"type":"result","value":42}]"#;
        let answer =
            serde_json::json!({"choices":[{"message":{"content":text},"finish_reason":"stop"}]});
        chat(&proxy, &origin, request, answer.to_string().as_bytes()).await?;
        proxy.stop().await?;
        let read = |args: &[&str]| String::from_utf8(stdout(cli(dir.path(), args)));
        let turns = read(&["turn", "list"])?;
        let id = turns.split('\t').next().unwrap();
        let shown = read(&["turn", "show", "--turn-id", id, "--full"])?;
        assert!(
            shown.contains("  1 UserMessage  what is it?\n      [image_url]\n"),
            "{shown}"
        );
        assert!(shown.contains(&format!("  2 Prose  {text}\n")), "{shown}");
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn a_repeated_request_shows_both_responses_and_the_request_once() -> Result<()> {
    timeout(Duration::from_secs(15), async {
        let dir = tempdir()?;
        let origin = TcpListener::bind("127.0.0.1:0").await?;
        let proxy = record(dir.path(), &origin, false).await?;
        // The first stream breaks off, so the client asks again.
        let (mut client, mut upstream) =
            chat_request(proxy.addresses[0], &origin, CHAT, PROMPT).await?;
        let part = r#"{"choices":[{"delta":{"content":"first"}}],"usage":{"total_tokens":4}}"#;
        let frame = format!("data: {part}\n\n");
        let wire = format!(
            "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{frame}\r\n0\r\n\r\n",
            frame.len()
        );
        upstream.write_all(wire.as_bytes()).await?;
        assert!(headers(&mut client).await?.starts_with("HTTP/1.1 200"));
        while !read_chunk(&mut client).await?.is_empty() {}
        wait_for(dir.path(), "exchange_finished", 1).await?;
        let answer = r#"{"choices":[{"message":{"content":"second"},"finish_reason":"stop"}],"usage":{"total_tokens":4}}"#;
        chat(&proxy, &origin, PROMPT, answer.as_bytes()).await?;
        proxy.stop().await?;
        let read = |args: &[&str]| String::from_utf8(stdout(cli(dir.path(), args)));
        let turns = read(&["turn", "list"])?;
        assert_eq!(turns.lines().count(), 1, "{turns}");
        let id = turns.split('\t').next().unwrap();
        let shown = read(&["turn", "show", "--turn-id", id])?;
        let lines: Vec<_> = shown.lines().collect();
        let starting = |start: &str| lines.iter().filter(|line| line.starts_with(start)).count();
        assert_eq!(starting("request  "), 1, "{shown}");
        assert_eq!(starting("response "), 2, "{shown}");
        assert!(lines.contains(&"  2 Prose  first"), "{shown}");
        assert!(lines.contains(&"  3 Prose  second"), "{shown}");
        assert!(lines.last().unwrap().contains("  total 8  "), "{shown}");
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn streamed_call_and_result_are_readable_during_capture_and_after_shutdown() -> Result<()> {
    const FIRST: &[u8] = br#"{"messages":[{"role":"system","content":"guide"},
        {"role":"assistant","content":"earlier"},{"role":"user","content":"read"}]}"#;
    const RESULT: &[u8] =
        br#"{"messages":[{"role":"tool","tool_call_id":"call1","content":"ok"}]}"#;
    timeout(Duration::from_secs(15), async {
        for raw in [false, true] {
            let dir = tempdir()?;
            let root = dir.path();
            let origin = TcpListener::bind("127.0.0.1:0").await?;
            let proxy = record(root, &origin, raw).await?;
            let stream = stream_call(&proxy, &origin, FIRST).await?;
            wait_for(root, "exchange_finished", 1).await?;
            chat(&proxy, &origin, RESULT, ANSWER).await?;
            wait_for(root, "exchange_finished", 2).await?;
            read_turn(root)?;
            let db = db(root)?;
            assert_eq!(count(&db, "capture_issue")?, 0);
            assert_eq!(
                count(
                    &db,
                    "step WHERE kind='ToolResult' AND parent_id IS NOT NULL"
                )?,
                1
            );
            let list = String::from_utf8(stdout(cli(root, &["exchange", "list"])))?;
            if raw {
                let ids: Vec<_> = list
                    .lines()
                    .map(|line| line.split('\t').next().unwrap())
                    .collect();
                assert_eq!(ids.len(), 2);
                for (id, upload, response) in
                    [(ids[0], RESULT, ANSWER), (ids[1], FIRST, &stream[..])]
                {
                    let found: bool = db.query_row(
                        "SELECT EXISTS(SELECT 1 FROM parsed_change WHERE exchange_id=?1)",
                        [id],
                        |r| r.get(0),
                    )?;
                    assert!(found);
                    check_content(root, id, "request", upload, true, &[])?;
                    check_content(root, id, "response", response, true, &[])?;
                }
            } else {
                assert!(list.is_empty());
                assert_eq!(count(&db, "event")?, 0);
                assert_eq!(count(&db, "blob WHERE kind='chunk'")?, 0);
            }
            proxy.stop().await?;
            read_turn(root)?;
        }
        anyhow::Ok(())
    })
    .await?
}

#[tokio::test]
async fn malformed_bodies_leave_issues_and_recording_continues() -> Result<()> {
    timeout(Duration::from_secs(10), async {
        for raw in [false, true] {
            let dir = tempdir()?;
            let origin = TcpListener::bind("127.0.0.1:0").await?;
            let proxy = record(dir.path(), &origin, raw).await?;
            chat(&proxy, &origin, b"{bad upload", ANSWER).await?;
            chat(&proxy, &origin, PROMPT, b"{bad response").await?;
            chat(&proxy, &origin, PROMPT, ANSWER).await?;
            wait_for(dir.path(), "exchange_finished", 3).await?;
            let db = db(dir.path())?;
            assert_eq!(count(&db, "capture_issue")?, 2);
            for stage in ["request", "response"] {
                let issues: i64 = db.query_row(
                    "SELECT count(*) FROM capture_issue WHERE stage=?1
                     AND kind='unparsed' AND detail NOT LIKE '%bad %'",
                    [stage],
                    |r| r.get(0),
                )?;
                assert_eq!(issues, 1);
            }
            assert_eq!(
                count(&db, "step WHERE kind='Prose' AND direction='response'")?,
                1
            );
            assert_eq!(count(&db, "event")? > 0, raw);
            proxy.stop().await?;
        }
        anyhow::Ok(())
    })
    .await?
}

#[tokio::test]
async fn both_modes_preserve_literal_destination_paths() -> Result<()> {
    timeout(Duration::from_secs(8), async {
        let dir = tempdir()?;
        let origin = TcpListener::bind("127.0.0.1:0").await?;
        let base = format!("http://{}", origin.local_addr()?);
        let paths = ["/model=x:openai", "/a=b/c=d:raw"];
        for (recording, protocol) in [
            (false, ""),
            (false, "openai="),
            (true, ""),
            (true, "openai="),
        ] {
            let mut cmd = Command::new(BIN);
            cmd.arg("proxy");
            if recording {
                cmd.arg("--store").arg(dir.path().join("conversation"));
            }
            for path in paths {
                cmd.arg("--route")
                    .arg(format!("{protocol}127.0.0.1:0={base}{path}"));
            }
            let proxy = Proxy::launch_routes(&mut cmd, paths.len()).await?;
            for (address, path) in proxy.addresses.iter().zip(paths) {
                let client = request_at(
                    *address,
                    b"GET /models?q=1 HTTP/1.1\r\nHost: local\r\nConnection: close\r\n\r\n",
                )
                .await?;
                let mut upstream = BufReader::new(origin.accept().await?.0);
                let head = headers(&mut upstream).await?;
                assert!(
                    head.starts_with(&format!("GET {path}/models?q=1 HTTP/1.1\r\n")),
                    "{head}"
                );
                reply((client, upstream.into_inner()), b"[]").await?;
            }
            proxy.stop().await?;
        }
        anyhow::Ok(())
    })
    .await?
}

#[tokio::test]
async fn non_chat_requests_keep_metadata_and_forward_both_bodies() -> Result<()> {
    timeout(Duration::from_secs(12), async {
        let json = "application/json";
        let metadata = [
            ("GET", "/v1/models", "application/json", b"".as_slice()),
            (
                "POST",
                "/v1/embeddings",
                "application/json",
                br#"{"input":"secret"}"#,
            ),
            (
                "POST",
                "/files",
                "multipart/form-data; boundary=b",
                b"--b\r\n\r\n\xff\r\n--b--\r\n",
            ),
            (
                "POST",
                "/v1/messages/count_tokens?model=test",
                "application/json",
                PROMPT,
            ),
        ];
        // These have the messages of a conversation, but no path that auto selects.
        let unselected = [
            ("POST", "/custom", json, PROMPT),
            ("POST", "/v1/messages/batches", json, PROMPT),
        ];
        let chat = [
            ("POST", CHAT, json, PROMPT),
            ("POST", "/v1/messages", json, PROMPT),
        ];
        let protocols = [
            ("openai", metadata.to_vec()),
            ("anthropic", metadata.to_vec()),
            ("auto", [&metadata[..], &unselected].concat()),
            ("raw", [&metadata[..], &unselected, &chat].concat()),
        ];
        for ((protocol, cases), raw) in protocols
            .iter()
            .flat_map(|case| [(case, false), (case, true)])
        {
            let dir = tempdir()?;
            let root = dir.path();
            let origin = TcpListener::bind("127.0.0.1:0").await?;
            let url = format!("http://{}", origin.local_addr()?);
            let proxy = Proxy::record_protocols(root, &[(protocol, url)], raw, None).await?;
            let response = b"opaque response";
            for &(method, path, media, body) in cases {
                reply(
                    request(proxy.addresses[0], &origin, method, path, media, body).await?,
                    response,
                )
                .await?;
            }
            wait_for(root, "exchange_finished", cases.len() as i64).await?;
            let db = db(root)?;
            for table in ["capture_issue", "session", "turn", "step"] {
                assert_eq!(count(&db, table)?, 0);
            }
            if !raw {
                assert_eq!(count(&db, "blob")?, 0);
            }
            let mut query = db.prepare(
                "SELECT exchange_id, inputs_json FROM parsed_change ORDER BY change_seq",
            )?;
            let mut rows = query.query([])?;
            for &(method, path, _, body) in cases {
                let path = path.split('?').next().unwrap();
                let mut facts = Vec::new();
                let mut id = String::new();
                for _ in 0..4 {
                    let row = rows.next()?.unwrap();
                    if id.is_empty() {
                        id = row.get(0)?;
                    }
                    assert_eq!(row.get_ref(0)?.as_str()?, id);
                    let inputs: Vec<serde_json::Value> =
                        serde_json::from_str(row.get_ref(1)?.as_str()?)?;
                    facts.extend(inputs);
                }
                assert_eq!(facts.len(), 4);
                assert_eq!(facts[0]["method"], method);
                assert_eq!(facts[0]["path"], path);
                let selected = match *protocol {
                    "auto" => "raw",
                    _ if path.ends_with("/count_tokens") => "raw",
                    protocol => protocol,
                };
                assert_eq!(facts[0]["protocol"], selected, "{protocol} {path}");
                assert_eq!(facts[1]["body_bytes"], body.len());
                assert_eq!(facts[1]["complete"], true);
                assert_eq!(facts[2]["status"], 200);
                assert_eq!(facts[3]["kind"], "exchange_finished");
                assert_eq!(facts[3]["res_bytes"], response.len());
                if raw {
                    assert_eq!(listed(root, path)?[0], id);
                    check_content(root, &id, "request", body, true, &[])?;
                    check_content(root, &id, "response", response, true, &[])?;
                }
            }
            assert!(rows.next()?.is_none());
            proxy.stop().await?;
        }
        anyhow::Ok(())
    })
    .await?
}

fn reject_truncated_stream(root: &Path, id: &str, direction: &str) {
    let output = cli(
        root,
        &[
            "exchange",
            "content",
            "--exchange-id",
            id,
            "--direction",
            direction,
            "--allow-partial",
            "--decode",
        ],
    );
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    assert!(!output.stderr.is_empty());
}

#[tokio::test]
async fn raw_content_checks_upload_and_response_completeness_independently() -> Result<()> {
    timeout(Duration::from_secs(10), async {
        let dir = tempdir()?;
        let root = dir.path();
        let origin = TcpListener::bind("127.0.0.1:0").await?;
        let proxy = record(root, &origin, true).await?;
        let gzip = encoding::encode("gzip", PROMPT);
        let prefix = &gzip[..gzip.len() - 4];

        for (path, upload, response) in [
            ("/abandoned", prefix, b"no".as_slice()),
            ("/failed", &gzip[..], prefix),
        ] {
            let head = format!(
                "POST {path} HTTP/1.1\r\nHost: local\r\nContent-Encoding: gzip\r\n\
                 Content-Length: {}\r\n\r\n",
                gzip.len()
            );
            let mut client = proxy.request(&[head.as_bytes(), upload].concat()).await?;
            let mut upstream = peer(&origin).await?;
            let mut received = vec![0; upload.len()];
            upstream.read_exact(&mut received).await?;
            assert_eq!(received, upload);
            if path == "/abandoned" {
                upstream
                    .get_mut()
                    .write_all(b"HTTP/1.1 413 Too Large\r\nContent-Length: 2\r\n\r\n")
                    .await?;
            } else {
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\n\r\n",
                    gzip.len()
                );
                upstream.get_mut().write_all(head.as_bytes()).await?;
            }
            upstream.get_mut().write_all(response).await?;
            headers(&mut client).await?;
            received.resize(response.len(), 0);
            client.read_exact(&mut received).await?;
            assert_eq!(received, response);
            drop(upstream);
            if path == "/abandoned" {
                drop(client);
                wait_for(root, "exchange_finished", 1).await?;
            } else {
                wait_for(root, "upstream_failed", 1).await?;
            }
        }
        proxy.stop().await?;
        let abandoned = &listed(root, "/abandoned")?[0];
        check_content(root, abandoned, "request", prefix, false, &[])?;
        reject_truncated_stream(root, abandoned, "request");
        check_content(root, abandoned, "response", b"no", true, &[])?;

        let failed = &listed(root, "/failed")?[0];
        check_content(root, failed, "request", &gzip, true, &[])?;
        check_content(root, failed, "request", PROMPT, true, &["--decode"])?;
        check_content(root, failed, "response", prefix, false, &[])?;
        reject_truncated_stream(root, failed, "response");
        anyhow::Ok(())
    })
    .await?
}
