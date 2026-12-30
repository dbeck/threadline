use std::fs;
use std::time::{Duration, UNIX_EPOCH};

use anyhow::Result;
use rusqlite::Connection;
use tempfile::{TempDir, tempdir};
use threadline_store::ConversationStore;
use threadline_store::conversation::{ParsedEvent, Request};
use threadline_transport::events::{
    ContentHeaders, EventKind, Protocol, RequestHeaders, TransportEvent,
};
use uuid::Uuid;

pub const A: Uuid = Uuid::from_u128(0x01930000000070008000000000000001);
pub const CONNECTION: Uuid = Uuid::from_u128(0x01930000000070008000000000000003);
pub const TIME: i64 = 1_100_000;

pub fn event(exchange_id: Uuid, sequence: u64, kind: EventKind) -> TransportEvent {
    TransportEvent {
        exchange_id,
        sequence,
        observed_at: UNIX_EPOCH + Duration::from_micros(TIME as u64),
        kind,
    }
}

pub fn start(id: Uuid, path: &str, coding: &str) -> TransportEvent {
    event(
        id,
        0,
        EventKind::RequestStarted {
            protocol: Protocol::OpenAi,
            connection_id: CONNECTION,
            headers: RequestHeaders {
                session_headers: vec![],
                user_agent: Some("client".into()),
                sdk_fingerprint: Some("sdk".into()),
                retry_count: Some(2),
                anthropic_version: None,
                anthropic_beta: vec![],
            },
            method: "POST".parse().unwrap(),
            path: Some(path.into()),
            content_headers: ContentHeaders {
                content_type: Some("application/json".parse().unwrap()),
                content_encoding: vec![coding.parse().unwrap()],
                content_length: None,
            },
        },
    )
}

pub fn chunk(id: Uuid, sequence: u64, offset: usize, data: &[u8]) -> TransportEvent {
    event(
        id,
        sequence,
        EventKind::RequestChunk {
            offset: offset as u64,
            bytes: data.to_vec().into(),
        },
    )
}

pub fn complete(id: Uuid, sequence: u64, size: usize) -> TransportEvent {
    event(
        id,
        sequence,
        EventKind::RequestComplete { bytes: size as u64 },
    )
}

pub fn store() -> Result<(TempDir, ConversationStore, Connection)> {
    let dir = tempdir()?;
    let writer = ConversationStore::open(dir.path())?;
    let db = Connection::open(dir.path().join("store.db"))?;
    Ok((dir, writer, db))
}

pub fn inputs(db: &Connection, seq: i64) -> Vec<ParsedEvent> {
    let text: String = db
        .query_row(
            "SELECT inputs_json FROM parsed_change WHERE change_seq=?1",
            [seq],
            |r| r.get(0),
        )
        .unwrap();
    serde_json::from_str(&text).unwrap()
}

pub fn request(db: &Connection, seq: i64) -> Box<Request> {
    let ParsedEvent::RequestComplete {
        request: Some(request),
        complete: true,
        ..
    } = inputs(db, seq).remove(0)
    else {
        panic!("missing request at {seq}");
    };
    request
}

pub fn count(db: &Connection, table: &str) -> i64 {
    db.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
        .unwrap()
}

pub fn blob(dir: &TempDir, db: &Connection, hash: &str) -> String {
    let path: String = db
        .query_row("SELECT path FROM blob WHERE hash=?1", [hash], |r| r.get(0))
        .unwrap();
    fs::read_to_string(dir.path().join("blobs").join(path)).unwrap()
}
