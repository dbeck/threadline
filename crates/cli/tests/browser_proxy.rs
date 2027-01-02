#![cfg(unix)]

use std::net::SocketAddr;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use anyhow::Result;
use rusqlite::Connection;
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::Command;
use tokio::time::{sleep, timeout};

#[allow(dead_code)]
mod common;
#[allow(dead_code)]
#[path = "common/browser.rs"]
mod fixture;
#[allow(dead_code)]
#[path = "common/proxy.rs"]
mod proxy;
use common::{assert_error, cli};
use fixture::{Browser, assert_shows, exchange};
use proxy::{BIN, Proxy, headers, peer, request_at};

const REQUEST: &str =
    r#"{"prompt_cache_key":"ui","messages":[{"role":"user","content":"UI_LIVE_QUESTION"}]}"#;
const ANSWER: &str =
    r#"{"choices":[{"message":{"content":"UI_LIVE_ANSWER"},"finish_reason":"stop"}]}"#;
const CHAT: &str = "/v1/chat/completions";

async fn start(root: &Path, origin: &TcpListener) -> Result<(Proxy, Browser)> {
    let mut cmd = Command::new(BIN);
    cmd.arg("--store").arg(root).args(["proxy", "--route"]);
    cmd.arg(format!("127.0.0.1:0=http://{}", origin.local_addr()?))
        .arg("--ui=127.0.0.1:0")
        .stdout(Stdio::null());
    let (proxy, address) = Proxy::launch(&mut cmd, 1, true).await?;
    let child = None;
    Ok((proxy, Browser { child, address }))
}

/// A browser connection that has shown a page and stays open.
async fn open_page(browser: &Browser) -> Result<BufReader<TcpStream>> {
    let wire = format!("HEAD / HTTP/1.1\r\nHost: {}\r\n\r\n", browser.address);
    let mut connection = request_at(browser.address.parse()?, wire.as_bytes()).await?;
    assert!(headers(&mut connection).await?.starts_with("HTTP/1.1 200"));
    Ok(connection)
}

async fn wait_for_close(address: SocketAddr) {
    while TcpStream::connect(address).await.is_ok() {
        sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn conversations_appear_while_the_proxy_records() -> Result<()> {
    timeout(Duration::from_secs(20), async {
        let dir = tempdir()?;
        let origin = TcpListener::bind("127.0.0.1:0").await?;
        let (proxy, browser) = start(dir.path(), &origin).await?;
        assert!(!browser.page("/sessions").contains("UI_LIVE_QUESTION"));
        exchange(proxy.addresses[0], &origin, CHAT, REQUEST, ANSWER).await?;
        // The client can receive the answer before the writer commits it.
        while !browser.page("/search?q=UI_LIVE_ANSWER").contains("/steps/") {
            sleep(Duration::from_millis(10)).await;
        }
        assert_shows(&browser.page("/sessions"), &["UI_LIVE_QUESTION"]);
        let (head, _) = browser.send("GET", "/", "attacker.example");
        assert!(head.starts_with("http/1.1 400"), "{head}");
        proxy.stop().await
    })
    .await?
}

#[test]
fn invalid_browser_options_start_nothing() {
    let dir = tempdir().unwrap();
    let root = dir.path().join("absent");
    let occupied = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = occupied.local_addr().unwrap();
    let busy = format!("--route={address}=http://localhost:1");
    let without_store = std::process::Command::new(BIN)
        .args(["proxy", &busy, "--ui"])
        .output()
        .unwrap();
    assert_error(without_store, 2, "--ui requires --store");
    for (option, reason) in [
        ("--ui=192.0.2.1:8799", "only listens on loopback addresses"),
        ("--ui=0.0.0.0:0", "only listens on loopback addresses"),
        ("--ui=127.0.0.1", "invalid value"),
    ] {
        assert_error(cli(&root, &["proxy", &busy, option]), 2, reason);
    }
    assert!(!root.exists());
}

#[tokio::test]
async fn an_occupied_browser_port_stops_the_start() -> Result<()> {
    let dir = tempdir()?;
    let occupied = TcpListener::bind("127.0.0.1:0").await?;
    let mut cmd = Command::new(BIN);
    cmd.arg("--store").arg(dir.path());
    cmd.args(["proxy", "--route=127.0.0.1:0=http://localhost:1"])
        .arg(format!("--ui={}", occupied.local_addr()?))
        .kill_on_drop(true);
    let output = timeout(Duration::from_secs(5), cmd.output()).await??;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        !stderr.contains("Listening on") && !stderr.contains("http://"),
        "{stderr}"
    );
    assert_error(output, 1, "bind browser listener");
    threadline_store::ConversationStore::open(dir.path())?.close()
}

#[tokio::test]
async fn ctrl_c_finishes_exchanges_but_not_browser_connections() -> Result<()> {
    timeout(Duration::from_secs(20), async {
        let dir = tempdir()?;
        let origin = TcpListener::bind("127.0.0.1:0").await?;
        let (proxy, browser) = start(dir.path(), &origin).await?;
        let _open = open_page(&browser).await?;
        let wire = format!(
            "POST {CHAT} HTTP/1.1\r\nHost: local\r\nContent-Length: {}\r\n\r\n{REQUEST}",
            REQUEST.len()
        );
        let mut client = request_at(proxy.addresses[0], wire.as_bytes()).await?;
        let mut upstream = peer(&origin).await?;
        upstream.read_exact(&mut vec![0; REQUEST.len()]).await?;
        proxy.interrupt()?;
        wait_for_close(proxy.addresses[0]).await;
        wait_for_close(browser.address.parse()?).await;
        let reply = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{ANSWER}",
            ANSWER.len()
        );
        upstream.write_all(reply.as_bytes()).await?;
        let mut received = String::new();
        client.read_to_string(&mut received).await?;
        assert!(received.ends_with(ANSWER), "{received}");
        // Well below the 30 seconds that a route may take.
        let output = timeout(Duration::from_secs(5), proxy.child.wait_with_output()).await??;
        assert!(
            output.status.success() && output.stderr.is_empty(),
            "{output:?}"
        );
        assert!(
            Browser::start(dir.path())
                .page("/search?q=UI_LIVE_ANSWER")
                .contains("/steps/")
        );
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn a_failed_writer_ends_the_browser_with_the_routes() -> Result<()> {
    timeout(Duration::from_secs(20), async {
        let dir = tempdir()?;
        let origin = TcpListener::bind("127.0.0.1:0").await?;
        let (proxy, browser) = start(dir.path(), &origin).await?;
        let mut open = open_page(&browser).await?;
        Connection::open(dir.path().join("store.db"))?.execute_batch(
            "CREATE TRIGGER reject_write BEFORE INSERT ON parsed_change
             BEGIN SELECT RAISE(ABORT, 'rejected write'); END;",
        )?;
        let _client = request_at(
            proxy.addresses[0],
            format!(
                "POST {CHAT} HTTP/1.1\r\nHost: local\r\nContent-Length: {}\r\n\r\n{REQUEST}",
                REQUEST.len()
            )
            .as_bytes(),
        )
        .await?;
        assert_error(proxy.child.wait_with_output().await?, 1, "rejected write");
        assert_eq!(open.read(&mut [0]).await?, 0);
        assert!(TcpStream::connect(&browser.address).await.is_err());
        Ok(())
    })
    .await?
}
