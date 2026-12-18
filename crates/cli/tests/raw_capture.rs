#![cfg(unix)]

use std::io::ErrorKind;
use std::net::SocketAddr;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags};
use serde_json::{Value, json};
use threadline_store::Store;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, Command as AsyncCommand};
use tokio::time::{sleep, timeout};

#[path = "../../../tests/encoding.rs"]
mod encoding;
use encoding::encode;

const BIN: &str = env!("CARGO_BIN_EXE_threadline");

struct Proxy {
    child: Child,
    addr: SocketAddr,
}

impl Proxy {
    async fn start(root: &Path, url: &str, store_first: bool) -> Result<Self> {
        let route = format!("127.0.0.1:0={url}");
        let mut cmd = AsyncCommand::new(BIN);
        if store_first {
            cmd.arg("--store").arg(root);
        }
        cmd.args(["proxy", "--route", &route]);
        if !store_first {
            cmd.arg("--store").arg(root);
        }
        let mut child = cmd
            .kill_on_drop(true)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()?;
        let mut log = BufReader::new(child.stderr.take().unwrap());
        let mut line = String::new();
        log.read_line(&mut line).await?;
        let addr = line
            .trim()
            .strip_prefix("Listening on ")
            .with_context(|| line.clone())?
            .parse()?;
        child.stderr = Some(log.into_inner());
        Ok(Self { child, addr })
    }

    async fn request(&self, wire: &[u8]) -> Result<BufReader<TcpStream>> {
        let mut socket = TcpStream::connect(self.addr).await?;
        socket.write_all(wire).await?;
        Ok(BufReader::new(socket))
    }

    fn interrupt(&self) -> Result<()> {
        ensure!(
            Command::new("kill")
                .args([
                    "-INT",
                    &self.child.id().context("proxy exited")?.to_string()
                ])
                .status()?
                .success(),
            "signal failed"
        );
        Ok(())
    }

    async fn stop(self) -> Result<()> {
        self.interrupt()?;
        let output = self.child.wait_with_output().await?;
        ensure!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        Ok(())
    }
}

async fn headers(peer: &mut BufReader<TcpStream>) -> Result<String> {
    let mut result = String::new();
    loop {
        let mut line = String::new();
        ensure!(peer.read_line(&mut line).await? > 0, "incomplete headers");
        if line == "\r\n" {
            return Ok(result);
        }
        result.push_str(&line);
    }
}

async fn read_chunk(peer: &mut BufReader<TcpStream>) -> Result<Vec<u8>> {
    let mut line = String::new();
    peer.read_line(&mut line).await?;
    let size = usize::from_str_radix(line.trim().split(';').next().unwrap_or(""), 16)?;
    if size == 0 {
        headers(peer).await?;
        return Ok(Vec::new());
    }
    let mut bytes = vec![0; size];
    peer.read_exact(&mut bytes).await?;
    let mut end = [0; 2];
    peer.read_exact(&mut end).await?;
    ensure!(&end == b"\r\n", "missing chunk delimiter");
    Ok(bytes)
}

async fn peer(origin: &TcpListener) -> Result<BufReader<TcpStream>> {
    let mut peer = BufReader::new(origin.accept().await?.0);
    headers(&mut peer).await?;
    Ok(peer)
}

fn db(root: &Path) -> Result<Connection> {
    Ok(Connection::open_with_flags(
        root.join("store.db"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?)
}

async fn wait_for(root: &Path, kind: &str) -> Result<()> {
    let db = db(root)?;
    loop {
        if db.query_row(
            "SELECT EXISTS(SELECT 1 FROM event WHERE type=?1)",
            [kind],
            |r| r.get::<_, bool>(0),
        )? {
            return Ok(());
        }
        sleep(Duration::from_millis(5)).await;
    }
}

struct Evidence {
    kind: String,
    payload: Value,
    chunk: Option<Vec<u8>>,
}

fn exchange(root: &Path, command: &str) -> Command {
    let mut cmd = Command::new(BIN);
    cmd.arg("--store").arg(root).args(["exchange", command]);
    cmd
}

fn listed(root: &Path, path: &str) -> Result<Vec<String>> {
    let output = exchange(root, "list").output()?;
    ensure!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stderr.is_empty());
    String::from_utf8(output.stdout)?
        .lines()
        .map(|line| line.split('\t').map(str::to_owned).collect::<Vec<_>>())
        .find(|fields| fields[3] == path)
        .with_context(|| format!("no exchange for {path}"))
}

fn check_content(
    root: &Path,
    id: &str,
    direction: &str,
    expected: &[u8],
    complete: bool,
    flags: &[&str],
) -> Result<()> {
    let mut cmd = exchange(root, "content");
    cmd.args(flags);
    cmd.args(["--exchange-id", id, "--direction", direction]);
    let output = cmd.output()?;
    if complete {
        assert!(output.status.success(), "{output:?}");
        assert!(output.stderr.is_empty());
        assert_eq!(output.stdout, expected);
    } else {
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
        assert!(String::from_utf8(output.stderr)?.contains(direction));
        let partial = cmd.arg("--allow-partial").output()?;
        assert!(partial.status.success(), "{partial:?}");
        assert_eq!(partial.stdout, expected);
        assert_eq!(
            String::from_utf8(partial.stderr)?,
            format!("exchange {id} {direction} body is incomplete; returning observed prefix\n")
        );
    }
    Ok(())
}

fn inspect_exchange(root: &Path, path: &str) -> Result<Vec<Evidence>> {
    let db = db(root)?;
    let store = Store::open(root)?;
    let summary = listed(root, path)?;
    assert_eq!(summary.len(), 11);
    let id = &summary[0];
    let shown = exchange(root, "show")
        .args(["--exchange-id", id])
        .output()?;
    ensure!(
        shown.status.success(),
        "{}",
        String::from_utf8_lossy(&shown.stderr)
    );
    assert!(shown.stderr.is_empty());
    let output = String::from_utf8(shown.stdout)?;
    let mut lines = output.lines();
    let mut stmt = db.prepare(
        "SELECT type, payload, blobs, event_id, ts_us FROM event
         WHERE exchange_id=?1 ORDER BY event_id COLLATE BINARY",
    )?;
    let mut rows = stmt.query([id])?;
    let mut records = Vec::new();
    while let Some(row) = rows.next()? {
        let payload: Value = serde_json::from_str(&row.get::<_, String>(1)?)?;
        let refs: Value = serde_json::from_str(&row.get::<_, String>(2)?)?;
        let ts_us: i64 = row.get(4)?;
        if records.is_empty() {
            assert_eq!(summary[1], ts_us.to_string());
            assert_eq!(summary[2], payload["method"]);
            assert_eq!(summary[3], payload["path"]);
        }
        assert_eq!(payload["sequence"], json!(records.len()));
        let line: Value = serde_json::from_str(lines.next().context("missing event")?)?;
        assert_eq!(
            line,
            json!({
                "event_id": row.get::<_, String>(3)?, "exchange_id": id, "sequence": records.len(),
                "ts_us": ts_us, "type": row.get::<_, String>(0)?, "payload": payload, "blobs": refs
            })
        );
        let chunk = refs["chunk"]
            .as_str()
            .map(|hash| store.get(hash))
            .transpose()?;
        records.push(Evidence {
            kind: row.get(0)?,
            payload,
            chunk,
        });
    }
    assert!(lines.next().is_none());
    let end = records.last().context("no events")?;
    let outcome = match end.kind.as_str() {
        "raw_completed" => "completed",
        "raw_failed" => "failed",
        _ => "interrupted",
    };
    assert_eq!(summary[4], outcome);
    assert_eq!(summary[5], end.payload["cause"].as_str().unwrap_or("-"));
    let provider = records.iter().find(|e| e.kind == "raw_response_started");
    let status = |value: &Value| value.as_u64().map_or_else(|| "-".into(), |n| n.to_string());
    assert_eq!(
        summary[6],
        provider.map_or_else(|| "-".into(), |e| status(&e.payload["status"]))
    );
    assert_eq!(summary[7], status(&end.payload["proxy_status"]));
    let request = body(&records, "raw_request_chunk");
    let response = body(&records, "raw_response_chunk");
    let uploaded = records.iter().any(|e| e.kind == "raw_request_complete");
    assert_eq!(summary[8], request.len().to_string());
    assert_eq!(summary[9], response.len().to_string());
    assert_eq!(summary[10], if uploaded { "yes" } else { "no" });
    check_content(root, id, "request", &request, uploaded, &[])?;
    check_content(root, id, "response", &response, outcome == "completed", &[])?;
    Ok(records)
}

fn body(rows: &[Evidence], kind: &str) -> Vec<u8> {
    let mut bytes = Vec::new();
    for row in rows.iter().filter(|r| r.kind == kind) {
        assert_eq!(row.payload["offset"], json!(bytes.len()));
        let part = row.chunk.as_ref().unwrap();
        assert_eq!(row.payload["bytes"], json!(part.len()));
        bytes.extend(part);
    }
    bytes
}

#[tokio::test]
async fn records_exact_bytes_and_drains_on_shutdown() -> Result<()> {
    timeout(Duration::from_secs(12), capture_binary_exchange()).await?
}

async fn capture_binary_exchange() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path().join("capture");
    let origin = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", origin.local_addr()?);
    let proxy = Proxy::start(&root, &url, true).await?;
    let mut client = proxy
        .request(
            b"POST /data?private=1 HTTP/1.1\r\nHost: local\r\n\
              Connection: close, session_id, x-stainless-runtime\r\n\
              Authorization: private\r\nCookie: private\r\nX-API-Key: private\r\nX-Other: private\r\n\
              session_id: private\r\nX-Session-Id: private\r\nX-Session-Affinity: private\r\n\
              X-Client-Request-Id: \r\nX-Client-Request-Id: chosen\r\nUser-Agent: agent/1\r\n\
              X-Stainless-Package-Version: 1.2\r\nX-Stainless-Lang: js\r\nX-Stainless-Arch: arm\r\n\
              X-Stainless-Runtime: private\r\nX-Stainless-Retry-Count: 2\r\n\
              Content-Type: application/octet-stream\r\nContent-Length: 4\r\n\r\n\x00\xffbc",
        )
        .await?;
    let mut upstream = BufReader::new(origin.accept().await?.0);
    let sent = headers(&mut upstream).await?.to_ascii_lowercase();
    assert!(sent.contains("/data?private=1"));
    assert!(sent.contains("authorization: private"));
    assert!(!sent.contains("session_id:"));
    let mut request = [0; 4];
    upstream.read_exact(&mut request).await?;
    // A gzip member containing an empty body.
    let gzip = [
        31, 139, 8, 0, 0, 0, 0, 0, 2, 3, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    ];
    upstream
        .get_mut()
        .write_all(
            b"HTTP/1.1 429 Limited\r\nTransfer-Encoding: chunked\r\n\
              Connection: minimax-request-id\r\nMinimax-Request-Id: private\r\n\
              Request-Id: private\r\nX-MM-Request-Id: provider\r\nSet-Cookie: private\r\n\
              alb_request_id: lb\r\nalb_receive_time: 1720000000.125\r\n\
              Content-Encoding: identity\r\nContent-Encoding: gzip\r\nTrailer: X-End\r\n\r\n14\r\n",
        )
        .await?;
    upstream.get_mut().write_all(&gzip).await?;
    upstream
        .get_mut()
        .write_all(b"\r\n0\r\nX-End: private\r\n\r\n")
        .await?;
    assert!(headers(&mut client).await?.starts_with("HTTP/1.1 429"));
    let mut response = Vec::new();
    loop {
        let part = read_chunk(&mut client).await?;
        if part.is_empty() {
            break;
        }
        response.extend(part);
    }
    assert_eq!(response, gzip);
    proxy.stop().await?;
    let records = inspect_exchange(&root, "/data")?;
    check_content(
        &root,
        &listed(&root, "/data")?[0],
        "response",
        b"",
        true,
        &["--decode"],
    )?;
    let start = &records[0].payload;
    assert_eq!(
        uuid::Uuid::parse_str(start["connection_id"].as_str().unwrap())?.get_version_num(),
        7
    );
    assert_eq!(
        start["identity"],
        json!({"source":"x-client-request-id","harness_id":"chosen"})
    );
    assert_eq!(start["user_agent"], "agent/1");
    assert_eq!(
        start["sdk_fingerprint"],
        "arch=arm; lang=js; package_version=1.2"
    );
    assert_eq!(start["retry_count"], 2);
    let response = &records
        .iter()
        .find(|row| row.kind == "raw_response_started")
        .unwrap()
        .payload;
    assert_eq!(response["provider_request_id"], "provider");
    assert_eq!(response["lb_request_id"], "lb");
    assert_eq!(response["provider_receive_time"], "1720000000.125");
    assert_eq!(request, *b"\x00\xffbc");
    assert_eq!(body(&records, "raw_request_chunk"), request);
    assert_eq!(body(&records, "raw_response_chunk"), gzip);
    assert_eq!(records.last().unwrap().kind, "raw_completed");
    assert_eq!(records.last().unwrap().payload["status"], 429);
    assert!(
        records.iter().any(
            |r| r.payload["content_headers"]["content_encoding"] == json!(["identity", "gzip"])
        )
    );
    assert!(
        !records
            .iter()
            .any(|r| r.payload.to_string().contains("private"))
    );
    let db = db(&root)?;
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM sqlite_schema WHERE type='table'",
            [],
            |r| r.get::<_, i64>(0)
        )?,
        7
    );
    for table in ["turn", "step", "section", "context_entry"] {
        assert_eq!(
            db.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r
                .get::<_, i64>(0))?,
            0
        );
    }
    assert!(
        Command::new(BIN)
            .arg("--store")
            .arg(&root)
            .args(["store", "verify"])
            .output()?
            .status
            .success()
    );
    Ok(())
}

#[tokio::test]
async fn interrupted_capture_preserves_its_prefix_and_restarts() -> Result<()> {
    timeout(Duration::from_secs(12), async {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path();
        let origin = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", origin.local_addr()?);
        let mut proxy = Proxy::start(root, &url, false).await?;
        let second = Command::new(BIN)
            .arg("--store")
            .arg(root)
            .args(["proxy", "--route", &format!("127.0.0.1:0={url}")])
            .output()?;
        assert_eq!(second.status.code(), Some(1));
        assert!(String::from_utf8(second.stderr)?.contains("another writer"));
        let _client = proxy
            .request(b"GET /interrupted HTTP/1.1\r\nHost: x\r\n\r\n")
            .await?;
        let mut upstream = peer(&origin).await?;
        upstream
            .get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\nabc")
            .await?;
        wait_for(root, "raw_response_chunk").await?;
        let active = listed(root, "/interrupted")?;
        assert_eq!(active[4], "interrupted");
        check_content(root, &active[0], "response", b"abc", false, &[])?;
        check_content(root, &active[0], "response", b"abc", false, &["--decode"])?;
        proxy.child.kill().await?;
        drop(upstream);
        drop(origin);
        let proxy = Proxy::start(root, &url, false).await?;
        let mut client = proxy
            .request(b"GET /refused HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
            .await?;
        assert!(headers(&mut client).await?.starts_with("HTTP/1.1 502"));
        proxy.stop().await?;
        let rows = inspect_exchange(root, "/interrupted")?;
        assert_eq!(body(&rows, "raw_response_chunk"), b"abc");
        assert_eq!(rows.last().unwrap().kind, "raw_response_chunk");
        let rows = inspect_exchange(root, "/refused")?;
        check_content(
            root,
            &listed(root, "/refused")?[0],
            "response",
            b"",
            false,
            &["--decode"],
        )?;
        let failure = rows.last().unwrap();
        assert_eq!(failure.kind, "raw_failed");
        assert_eq!(failure.payload["cause"], "upstream_connect");
        assert_eq!(failure.payload["proxy_status"], 502);
        assert!(failure.payload["provider_status"].is_null());
        assert!(body(&rows, "raw_response_chunk").is_empty());
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn a_failed_append_stops_the_listener_even_during_drain() -> Result<()> {
    timeout(Duration::from_secs(12), async {
        for interrupt in [false, true] {
            let tmp = tempfile::tempdir()?;
            let origin = TcpListener::bind("127.0.0.1:0").await?;
            let proxy = Proxy::start(
                tmp.path(),
                &format!("http://{}", origin.local_addr()?),
                true,
            )
            .await?;
            let _client = proxy
                .request(b"POST /failure HTTP/1.1\r\nHost: x\r\nContent-Length: 2\r\n\r\nab")
                .await?;
            let mut upstream = peer(&origin).await?;
            wait_for(tmp.path(), "raw_request_complete").await?;
            let db = Connection::open(tmp.path().join("store.db"))?;
            db.execute_batch(
                "BEGIN IMMEDIATE; CREATE TRIGGER write_failure BEFORE INSERT ON event
                BEGIN SELECT RAISE(ABORT,'injected writer failure'); END;",
            )?;
            upstream
                .get_mut()
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\na")
                .await?;
            if interrupt {
                proxy.interrupt()?;
            }
            db.execute_batch("COMMIT")?;
            let addr = proxy.addr;
            let output = proxy.child.wait_with_output().await?;
            assert_eq!(output.status.code(), Some(1));
            let diagnostic = String::from_utf8(output.stderr)?;
            assert!(
                diagnostic.contains("injected writer failure"),
                "{diagnostic}"
            );
            assert_eq!(
                TcpStream::connect(addr).await.unwrap_err().kind(),
                ErrorKind::ConnectionRefused
            );
            assert_eq!(
                db.query_row(
                    "SELECT count(*) FROM event WHERE type='raw_completed'",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                0
            );
        }
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn early_replies_preserve_the_upload_disposition() -> Result<()> {
    timeout(Duration::from_secs(15), async {
        for abandon in [false, true] {
            let root = tempfile::tempdir()?;
            let origin = TcpListener::bind("127.0.0.1:0").await?;
            let proxy = Proxy::start(
                root.path(),
                &format!("http://{}", origin.local_addr()?),
                false,
            )
            .await?;
            let mut client = proxy
                .request(b"POST /early HTTP/1.1\r\nHost: x\r\nContent-Length: 6\r\n\r\nabc")
                .await?;
            let mut upstream = peer(&origin).await?;
            let mut bytes = [0; 3];
            upstream.read_exact(&mut bytes).await?;
            upstream
                .get_mut()
                .write_all(b"HTTP/1.1 413 Too Large\r\nContent-Length: 1\r\n\r\n")
                .await?;
            assert!(headers(&mut client).await?.starts_with("HTTP/1.1 413"));
            if !abandon {
                client.get_mut().write_all(b"def").await?;
                upstream.read_exact(&mut bytes).await?;
            }
            upstream.get_mut().write_all(b"x").await?;
            drop(upstream);
            assert_eq!(client.read_u8().await?, b'x');
            drop(client);
            proxy.stop().await?;
            let rows = inspect_exchange(root.path(), "/early")?;
            let end = rows.last().unwrap();
            assert_eq!(end.kind, "raw_completed");
            assert_eq!(end.payload["status"], 413);
            assert_eq!(end.payload["body"]["request_complete"], !abandon);
            let expected: &[u8] = if abandon { b"abc" } else { b"abcdef" };
            assert_eq!(body(&rows, "raw_request_chunk"), expected);
            assert_eq!(body(&rows, "raw_response_chunk"), b"x");
        }
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn distinguishes_provider_502_truncation_disconnect_and_rejection() -> Result<()> {
    timeout(Duration::from_secs(15), async {
        let root = tempfile::tempdir()?;
        let origin = TcpListener::bind("127.0.0.1:0").await?;
        let proxy = Proxy::start(
            root.path(),
            &format!("http://{}", origin.local_addr()?),
            true,
        )
        .await?;
        for path in ["provider", "truncated", "disconnect", "head"] {
            let method = if path == "head" { "HEAD" } else { "GET" };
            let connection = if path == "disconnect" {
                "keep-alive"
            } else {
                "close"
            };
            let mut client = proxy
                .request(
                    format!(
                        "{method} /{path} HTTP/1.1\r\nHost: x\r\nConnection: {connection}\r\n\r\n"
                    )
                    .as_bytes(),
                )
                .await?;
            let mut upstream = timeout(Duration::from_secs(4), peer(&origin))
                .await
                .with_context(|| format!("provider received no {path} request"))??;
            let wire: &[u8] = match path {
                "provider" => {
                    b"HTTP/1.1 502 Provider\r\nConnection: close\r\nContent-Length: 1\r\n\r\nx"
                }
                "head" => b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 42\r\n\r\n",
                _ => b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 3\r\n\r\nx",
            };
            upstream.get_mut().write_all(wire).await?;
            headers(&mut client).await?;
            if path != "head" {
                assert_eq!(client.read_u8().await?, b'x');
            }
            if path == "disconnect" {
                drop(client);
                assert_eq!(
                    timeout(Duration::from_secs(4), upstream.read(&mut [0]))
                        .await
                        .context("provider connection stayed open after client disconnected")??,
                    0
                );
            } else {
                drop(upstream);
                assert_eq!(client.read(&mut [0]).await?, 0);
            }
        }
        let mut rejected = proxy
            .request(
                b"GET /reject HTTP/1.1\r\nHost: x\r\nUpgrade: test\r\nConnection: upgrade\r\n\r\n",
            )
            .await?;
        assert!(headers(&mut rejected).await?.starts_with("HTTP/1.1 501"));
        proxy.stop().await?;
        for (path, cause) in [
            ("/truncated", "upstream_body"),
            ("/disconnect", "downstream_cancelled"),
            ("/reject", "unsupported_request"),
        ] {
            let rows = inspect_exchange(root.path(), path)?;
            let end = rows.last().unwrap();
            assert_eq!(end.kind, "raw_failed");
            assert_eq!(end.payload["cause"], cause);
            if path == "/reject" {
                assert_eq!(end.payload["proxy_status"], 501);
            } else {
                assert_eq!(end.payload["provider_status"], 200);
                assert!(end.payload["proxy_status"].is_null());
                assert_eq!(body(&rows, "raw_response_chunk"), b"x");
            }
        }
        let head = inspect_exchange(root.path(), "/head")?;
        assert!(
            head.iter()
                .any(|r| r.payload["content_headers"]["content_length"] == 42)
        );
        assert_eq!(head.last().unwrap().payload["body"]["response_bytes"], 0);
        let provider = inspect_exchange(root.path(), "/provider")?;
        assert_eq!(provider.last().unwrap().kind, "raw_completed");
        assert_eq!(provider.last().unwrap().payload["status"], 502);
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn a_shutdown_deadline_drains_its_terminal_event() -> Result<()> {
    timeout(Duration::from_secs(45), async {
        let root = tempfile::tempdir()?;
        let origin = TcpListener::bind("127.0.0.1:0").await?;
        let proxy = Proxy::start(
            root.path(),
            &format!("http://{}", origin.local_addr()?),
            true,
        )
        .await?;
        let _client = proxy
            .request(b"GET /grace HTTP/1.1\r\nHost: x\r\n\r\n")
            .await?;
        let _stalled = peer(&origin).await?;
        proxy.interrupt()?;
        let output = proxy.child.wait_with_output().await?;
        assert_eq!(output.status.code(), Some(1));
        assert!(String::from_utf8(output.stderr)?.contains("deadline"));
        let rows = inspect_exchange(root.path(), "/grace")?;
        assert_eq!(rows.last().unwrap().payload["cause"], "shutdown_deadline");
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn a_stalled_tls_handshake_records_the_local_deadline() -> Result<()> {
    timeout(Duration::from_secs(20), async {
        let root = tempfile::tempdir()?;
        let origin = TcpListener::bind("127.0.0.1:0").await?;
        let proxy = Proxy::start(
            root.path(),
            &format!("https://{}", origin.local_addr()?),
            true,
        )
        .await?;
        let mut client = proxy
            .request(b"GET /tls HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
            .await?;
        let _stalled = origin.accept().await?;
        assert!(headers(&mut client).await?.starts_with("HTTP/1.1 504"));
        proxy.stop().await?;
        let rows = inspect_exchange(root.path(), "/tls")?;
        let end = &rows.last().unwrap().payload;
        assert_eq!(end["cause"], "connect_timeout");
        assert_eq!(end["proxy_status"], 504);
        assert!(end["provider_status"].is_null());
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn paused_capture_applies_backpressure_and_resumes_without_a_gap() -> Result<()> {
    timeout(Duration::from_secs(10), pause_and_resume_capture()).await?
}

async fn pause_and_resume_capture() -> Result<()> {
    use threadline_transport::events::TransportEvents;
    use tokio::sync::oneshot;
    let root = tempfile::tempdir()?;
    let mut store = threadline_store::CaptureStore::open(root.path())?;
    let events = TransportEvents::default();
    let mut receiver = events.subscribe(1, 1)?;
    let (resume, paused) = oneshot::channel::<()>();
    let writer = tokio::task::spawn_blocking(move || {
        paused.blocking_recv()?;
        threadline_capture::record(&mut receiver, &mut store)
    });
    let origin = TcpListener::bind("127.0.0.1:0").await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let (stop, stopped) = oneshot::channel();
    let server = tokio::spawn(threadline_transport::serve_with_events(
        listener,
        format!("http://{}", origin.local_addr()?).parse()?,
        async {
            let _ = stopped.await;
        },
        events,
    ));
    let mut client = BufReader::new(TcpStream::connect(addr).await?);
    client.get_mut().write_all(b"POST /paused HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n2\r\nab\r\n").await?;
    let mut upstream = peer(&origin).await?;
    assert!(upstream.buffer().is_empty());
    assert_eq!(
        upstream.get_ref().try_read(&mut [0]).unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    resume.send(()).unwrap();
    let mut prefix = Vec::new();
    while prefix.len() < 2 {
        let bytes = read_chunk(&mut upstream).await?;
        ensure!(!bytes.is_empty(), "upload ended before prefix");
        prefix.extend(bytes);
    }
    assert_eq!(prefix, b"ab");
    client
        .get_mut()
        .write_all(b"1\r\nc\r\n0\r\nTrailer: omit\r\n\r\n")
        .await?;
    wait_for(root.path(), "raw_request_complete").await?;
    upstream
        .get_mut()
        .write_all(b"HTTP/1.1 204 No Content\r\n\r\n")
        .await?;
    assert!(headers(&mut client).await?.starts_with("HTTP/1.1 204"));
    stop.send(()).unwrap();
    server.await??;
    writer.await??;
    let rows = inspect_exchange(root.path(), "/paused")?;
    assert_eq!(body(&rows, "raw_request_chunk"), b"abc");
    assert_eq!(rows.last().unwrap().payload["status"], 204);
    Ok(())
}

#[tokio::test]
async fn interleaved_exchanges_keep_independent_sequences_and_offsets() -> Result<()> {
    timeout(Duration::from_secs(12), async {
        let root = tempfile::tempdir()?;
        let origin = TcpListener::bind("127.0.0.1:0").await?;
        let proxy = Proxy::start(
            root.path(),
            &format!("http://{}", origin.local_addr()?),
            true,
        )
        .await?;
        let mut first = proxy
            .request(b"POST /first HTTP/1.1\r\nHost: x\r\nContent-Length: 2\r\n\r\na")
            .await?;
        let mut first_peer = peer(&origin).await?;
        assert_eq!(first_peer.read_u8().await?, b'a');
        let mut second = proxy
            .request(b"POST /second HTTP/1.1\r\nHost: x\r\nContent-Length: 1\r\n\r\nz")
            .await?;
        let mut second_peer = peer(&origin).await?;
        assert_eq!(second_peer.read_u8().await?, b'z');
        second_peer
            .get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\n2")
            .await?;
        headers(&mut second).await?;
        assert_eq!(second.read_u8().await?, b'2');
        first.get_mut().write_all(b"b").await?;
        assert_eq!(first_peer.read_u8().await?, b'b');
        first_peer
            .get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\n1")
            .await?;
        headers(&mut first).await?;
        assert_eq!(first.read_u8().await?, b'1');
        drop((first, second));
        proxy.stop().await?;
        for (path, request, response) in
            [("/first", b"ab".as_slice(), b"1"), ("/second", b"z", b"2")]
        {
            let rows = inspect_exchange(root.path(), path)?;
            assert_eq!(body(&rows, "raw_request_chunk"), request);
            assert_eq!(body(&rows, "raw_response_chunk"), response);
            assert_eq!(rows.last().unwrap().kind, "raw_completed");
        }
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn decodes_captured_uploads_and_responses_without_changing_evidence() -> Result<()> {
    timeout(Duration::from_secs(20), async {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path();
        let origin = TcpListener::bind("127.0.0.1:0").await?;
        let proxy = Proxy::start(root, &format!("http://{}", origin.local_addr()?), true).await?;
        let request = b"request\0\xff";
        let response = b"\x80response\n";
        let mut cases = Vec::new();
        for encodings in [
            &["identity"][..],
            &["gzip"],
            &["x-gzip"],
            &["deflate"],
            &["br"],
            &["zstd"],
            &["gzip, br"],
            &["gzip", "br"],
        ] {
            let encoded = |bytes: &[u8]| {
                encodings
                    .iter()
                    .flat_map(|field| field.split(", "))
                    .fold(bytes.to_vec(), |body, coding| encode(coding, &body))
            };
            let upload = encoded(request);
            let reply = encoded(response);
            let path = format!("/encoded-{}", cases.len());
            let mut fields = String::from("Connection: close\r\n");
            for value in encodings {
                fields.push_str(&format!("Content-Encoding: {value}\r\n"));
            }
            let mut wire = format!(
                "POST {path} HTTP/1.1\r\nHost: x\r\n{fields}Content-Length: {}\r\n\r\n",
                upload.len()
            )
            .into_bytes();
            wire.extend_from_slice(&upload);
            let mut client = proxy.request(&wire).await?;
            let mut upstream = peer(&origin).await?;
            let mut forwarded = vec![0; upload.len()];
            upstream.read_exact(&mut forwarded).await?;
            assert_eq!(forwarded, upload);
            let head = format!(
                "HTTP/1.1 200 OK\r\n{fields}Content-Length: {}\r\n\r\n",
                reply.len()
            );
            upstream.get_mut().write_all(head.as_bytes()).await?;
            upstream.get_mut().write_all(&reply).await?;
            headers(&mut client).await?;
            let mut received = Vec::new();
            client.read_to_end(&mut received).await?;
            assert_eq!(received, reply);
            cases.push((path, upload, reply));
        }
        proxy.stop().await?;
        let before = exchange(root, "list").output()?.stdout;
        for (path, upload, reply) in cases {
            let id = &listed(root, &path)?[0];
            let show = || exchange(root, "show").args(["--exchange-id", id]).output();
            let original = show()?;
            assert!(original.status.success());
            for (direction, raw, plain) in [
                ("request", upload, request.as_slice()),
                ("response", reply, response.as_slice()),
            ] {
                check_content(root, id, direction, plain, true, &["--decode"])?;
                check_content(root, id, direction, &raw, true, &[])?;
            }
            assert_eq!(original.stdout, show()?.stdout);
        }
        assert_eq!(before, exchange(root, "list").output()?.stdout);
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn bodyless_responses_need_no_compressed_frame() -> Result<()> {
    timeout(Duration::from_secs(10), async {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path();
        let origin = TcpListener::bind("127.0.0.1:0").await?;
        let proxy = Proxy::start(root, &format!("http://{}", origin.local_addr()?), true).await?;
        for (method, status, length) in [
            ("HEAD", "200 OK", "Content-Length: 42\r\n"),
            ("GET", "304 Not Modified", "Content-Length: 42\r\n"),
            ("GET", "204 No Content", ""),
        ] {
            let path = &status[..3];
            let wire = format!("{method} /{path} HTTP/1.1\r\nHost: x\r\nIf-None-Match: \"v\"\r\nConnection: close\r\n\r\n");
            let mut client = proxy.request(wire.as_bytes()).await?;
            let mut upstream = peer(&origin).await?;
            let reply = format!("HTTP/1.1 {status}\r\nConnection: close\r\nContent-Encoding: gzip\r\n{length}\r\n");
            upstream.get_mut().write_all(reply.as_bytes()).await?;
            assert!(headers(&mut client).await?.starts_with(&format!("HTTP/1.1 {status}")));
            assert_eq!(client.read(&mut [0]).await?, 0);
        }
        proxy.stop().await?;
        for path in ["/200", "/304", "/204"] {
            let records = inspect_exchange(root, path)?;
            let start = records.iter().find(|e| e.kind == "raw_response_started").unwrap();
            let fields = &start.payload["content_headers"];
            assert_eq!(fields["content_encoding"], json!(["gzip"]));
            assert_eq!(fields["content_length"], if path == "/204" {Value::Null} else {json!(42)});
            check_content(root, &listed(root, path)?[0], "response", b"", true, &["--decode"])?;
        }
        Ok(())
    }).await?
}

#[tokio::test]
async fn valid_gzip_prefix_still_requires_transport_opt_in() -> Result<()> {
    timeout(Duration::from_secs(10), async {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path();
        let origin = TcpListener::bind("127.0.0.1:0").await?;
        let proxy = Proxy::start(root, &format!("http://{}", origin.local_addr()?), true).await?;
        let mut client = proxy
            .request(b"POST /prefix HTTP/1.1\r\nHost: x\r\nContent-Length: 3\r\n\r\nabc")
            .await?;
        let mut upstream = peer(&origin).await?;
        upstream.read_exact(&mut [0; 3]).await?;
        let gzip = encode("gzip", b"first member");
        let head = format!(
            "HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\n\r\n",
            gzip.len() + 1
        );
        upstream.get_mut().write_all(head.as_bytes()).await?;
        upstream.get_mut().write_all(&gzip).await?;
        headers(&mut client).await?;
        let mut received = vec![0; gzip.len()];
        client.read_exact(&mut received).await?;
        assert_eq!(received, gzip);
        wait_for(root, "raw_response_chunk").await?;
        let id = &listed(root, "/prefix")?[0];
        check_content(root, id, "response", b"first member", false, &["--decode"])?;
        drop(upstream);
        wait_for(root, "raw_failed").await?;
        proxy.stop().await?;
        check_content(root, id, "response", b"first member", false, &["--decode"])?;
        check_content(root, id, "request", b"abc", true, &["--decode"])?;
        Ok(())
    })
    .await?
}
