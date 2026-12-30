use std::fs;
use std::time::{Duration, UNIX_EPOCH};

use anyhow::Result;
use rusqlite::Connection;
use tempfile::{TempDir, tempdir};
use threadline_capture::ExchangeCapture;
use threadline_store::ConversationStore;
use threadline_store::conversation::{ModelEvent, ParsedEvent, Request};
use threadline_transport::events::{
    BodySummary, ContentHeaders, EventKind, Failure, Protocol, RequestHeaders, ResponseHeaders,
    TransportEvent,
};
use uuid::Uuid;

pub const A: Uuid = Uuid::from_u128(0x01930000000070008000000000000001);
pub const CONNECTION: Uuid = Uuid::from_u128(0x01930000000070008000000000000003);
pub const CHAT: &str = "/v1/chat/completions";
pub const MESSAGES: &str = "/v1/messages";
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
    String::from_utf8(blob_bytes(dir, db, hash)).unwrap()
}

pub fn blob_bytes(dir: &TempDir, db: &Connection, hash: &str) -> Vec<u8> {
    let path: String = db
        .query_row("SELECT path FROM blob WHERE hash=?1", [hash], |r| r.get(0))
        .unwrap();
    fs::read(dir.path().join("blobs").join(path)).unwrap()
}

pub fn headers(id: Uuid, seq: u64, status: u16, streaming: bool, coding: &str) -> TransportEvent {
    let media = if streaming {
        "text/event-stream; charset=utf-8"
    } else {
        "application/json"
    };
    event(
        id,
        seq,
        EventKind::ResponseStarted {
            status: status.try_into().unwrap(),
            headers: ResponseHeaders {
                provider_request_id: Some("provider".into()),
                lb_request_id: Some("balancer".into()),
                provider_receive_time: Some("time".into()),
            },
            content_headers: ContentHeaders {
                content_type: Some(media.parse().unwrap()),
                content_encoding: vec![coding.parse().unwrap()],
                content_length: None,
            },
        },
    )
}

pub fn response_chunk(id: Uuid, seq: u64, offset: usize, bytes: &[u8]) -> TransportEvent {
    event(
        id,
        seq,
        EventKind::ResponseChunk {
            offset: offset as u64,
            bytes: bytes.to_vec().into(),
        },
    )
}

pub fn terminal(
    id: Uuid,
    seq: u64,
    status: u16,
    body: BodySummary,
    failed: bool,
) -> TransportEvent {
    let status = status.try_into().unwrap();
    let kind = if failed {
        EventKind::Failed {
            cause: Failure::DownstreamCancelled,
            provider_status: Some(status),
            proxy_status: None,
            body,
        }
    } else {
        EventKind::Completed { status, body }
    };
    let mut end = event(id, seq, kind);
    end.observed_at += Duration::from_millis(21);
    end
}

pub struct Reply<'a> {
    pub protocol: Protocol,
    pub bytes: &'a [u8],
    pub streaming: bool,
    pub coding: &'a str,
    pub width: usize,
    pub status: u16,
    pub failed: bool,
}

impl<'a> Reply<'a> {
    pub fn sse(bytes: &'a [u8]) -> Self {
        Self {
            protocol: Protocol::OpenAi,
            bytes,
            streaming: true,
            coding: "identity",
            width: usize::MAX,
            status: 200,
            failed: false,
        }
    }

    pub fn json(bytes: &'a [u8]) -> Self {
        Self {
            streaming: false,
            ..Self::sse(bytes)
        }
    }

    pub fn events(&self, id: Uuid, request: &[u8]) -> Vec<TransportEvent> {
        let path = match self.protocol {
            Protocol::Anthropic => MESSAGES,
            _ => CHAT,
        };
        let mut begin = start(id, path, "identity");
        if let EventKind::RequestStarted {
            protocol,
            connection_id,
            ..
        } = &mut begin.kind
        {
            *protocol = self.protocol;
            *connection_id = Uuid::from_u128(id.as_u128() + 100);
        }
        let mut events = vec![
            begin,
            chunk(id, 1, 0, request),
            complete(id, 2, request.len()),
            headers(id, 3, self.status, self.streaming, self.coding),
        ];
        let mut offset = 0;
        for bytes in self.bytes.chunks(self.width) {
            events.push(response_chunk(id, events.len() as u64, offset, bytes));
            offset += bytes.len();
        }
        let summary = BodySummary {
            request_bytes: request.len() as u64,
            request_complete: true,
            response_bytes: offset as u64,
        };
        events.push(terminal(
            id,
            events.len() as u64,
            self.status,
            summary,
            self.failed,
        ));
        events
    }
}

pub fn send(
    writer: &mut ConversationStore,
    raw: bool,
    events: Vec<TransportEvent>,
) -> Result<Vec<ModelEvent>> {
    let capture = ExchangeCapture::new(writer);
    let mut capture = if raw { capture.with_raw() } else { capture };
    let mut notifications = Vec::new();
    for event in events {
        notifications.extend(capture.apply(&event)?.1);
    }
    Ok(notifications)
}

pub fn recorded(db: &Connection, id: Uuid) -> Vec<ParsedEvent> {
    db.prepare("SELECT change_seq FROM parsed_change WHERE exchange_id=?1 ORDER BY change_seq")
        .unwrap()
        .query_map([id.to_string()], |row| row.get(0))
        .unwrap()
        .flat_map(|seq| inputs(db, seq.unwrap()))
        .collect()
}
