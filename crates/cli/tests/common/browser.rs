use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use rusqlite::{Connection, params};
use tempfile::{TempDir, tempdir};
use threadline_store::Store;

use crate::proxy;

pub struct Browser {
    pub child: Child,
    pub address: String,
}

impl Browser {
    pub fn start(root: &Path) -> Self {
        Self::start_at(root, "127.0.0.1:0")
    }

    pub fn start_at(root: &Path, address: &str) -> Self {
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
    pub fn send(&self, method: &str, path: &str, host: &str) -> (String, String) {
        let (head, body) = self.request(method, path, host);
        (head, String::from_utf8(body).unwrap())
    }

    pub fn send_bytes(&self, path: &str) -> (String, Vec<u8>) {
        self.request("GET", path, &self.address)
    }

    fn request(&self, method: &str, path: &str, host: &str) -> (String, Vec<u8>) {
        let mut socket = TcpStream::connect(&self.address).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        write!(
            socket,
            "{method} {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n"
        )
        .unwrap();
        let mut response = Vec::new();
        socket.read_to_end(&mut response).unwrap();
        let end = response
            .windows(4)
            .position(|part| part == b"\r\n\r\n")
            .unwrap();
        let body = response.split_off(end + 4);
        (String::from_utf8(response).unwrap().to_lowercase(), body)
    }

    pub fn page(&self, path: &str) -> String {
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

pub struct Fixture {
    pub dir: TempDir,
    pub db: Connection,
}

impl Fixture {
    pub fn new() -> Self {
        let dir = tempdir().unwrap();
        drop(Store::open(dir.path()).unwrap());
        let db = Connection::open(dir.path().join("store.db")).unwrap();
        Self { dir, db }
    }

    pub fn browse(&self) -> Browser {
        Browser::start(self.dir.path())
    }

    pub fn browse_page(&self, path: &str) -> String {
        self.browse().page(path)
    }

    pub fn session(&self, id: &str, started: i64) {
        self.db
            .execute(
                "INSERT INTO session(session_id, started_ts_us, last_ts_us) VALUES (?1, ?2, ?2)",
                params![id, started],
            )
            .unwrap();
    }

    pub fn group(&self, session: &str, group: &str, account: &str, role: &str) {
        self.db
            .execute(
                "UPDATE session SET group_session_id = ?2, group_account_uuid = ?3,
                                    harness_role = ?4
                 WHERE session_id = ?1",
                [session, group, account, role],
            )
            .unwrap();
    }

    pub fn turn(&self, id: &str, session: &str, seq: i64, kind: &str, status: &str, started: i64) {
        self.db
            .execute(
                "INSERT INTO turn(turn_id, session_id, seq, kind, status, started_ts_us)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![id, session, seq, kind, status, started],
            )
            .unwrap();
    }

    /// A step whose exchange has the same ID, so it is a request or a response of its own.
    pub fn step(&self, id: &str, turn: &str, seq: i64, kind: &str, direction: &str, text: &str) {
        let hash = Store::open(self.dir.path())
            .unwrap()
            .put("text", text.as_bytes())
            .unwrap();
        self.db
            .execute(
                "INSERT INTO step(step_id, turn_id, session_id, seq, kind, direction, provenance,
                                  content_hash, bytes, ts_us, exchange_id)
                 SELECT ?1, turn_id, session_id, ?3, ?4, ?5, 'observed', ?6, ?7,
                        started_ts_us + ?3, ?1
                 FROM turn WHERE turn_id = ?2",
                params![id, turn, seq, kind, direction, hash, text.len() as i64],
            )
            .unwrap();
    }

    pub fn answer(&self, id: &str, turn: &str, seq: i64, model: Option<&str>) {
        self.step(id, turn, seq, "Prose", "response", "answer");
        self.db
            .execute(
                "UPDATE step SET served_model = ?2 WHERE step_id = ?1",
                params![id, model],
            )
            .unwrap();
    }

    /// A completed work turn that opens with a question and gets one answer.
    pub fn work(&self, id: &str, session: &str, seq: i64, question: &str, model: Option<&str>) {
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

    pub fn set(&self, step: &str, columns: &str) {
        let sql = format!("UPDATE step SET {columns} WHERE step_id = ?1");
        assert_eq!(self.db.execute(&sql, [step]).unwrap(), 1);
    }
}

pub fn next_page(page: &str) -> Option<&str> {
    let (_, link) = page.split_once("rel=\"next\" href=\"")?;
    Some(link.split_once('"').unwrap().0)
}

/// Follow a link as a client would, with its HTML entities decoded.
pub fn follow(browser: &Browser, link: &str) -> String {
    browser.page(&link.replace("&amp;", "&"))
}

/// Sends a request through a recording proxy and answers it.
pub async fn exchange(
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
