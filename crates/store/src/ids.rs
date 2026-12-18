use sha2::{Digest, Sha256};
use uuid::Uuid;

// Reapplying the same source at the same instant must reproduce the same UUID.
fn derive(ts_us: i64, key: &str) -> String {
    let mut bytes = [0; 16];
    let ms = (ts_us / 1000).max(0) as u64;
    bytes[..6].copy_from_slice(&ms.to_be_bytes()[2..]);
    bytes[6..].copy_from_slice(&Sha256::digest(key.as_bytes())[..10]);
    bytes[6] = 0x70 | (bytes[6] & 0x0f);
    bytes[8] = 0x80 | (bytes[8] & 0x3f);
    Uuid::from_bytes(bytes).to_string()
}

pub fn session(ts_us: i64, sessions_made: u64) -> String {
    derive(ts_us, &format!("session:{ts_us}:{sessions_made}"))
}

pub fn turn(ts_us: i64, session: &str, seq: i64) -> String {
    derive(ts_us, &format!("turn:{session}:{seq}"))
}

pub fn history(ts_us: i64, session: &str) -> String {
    derive(ts_us, &format!("{session}:history"))
}

pub fn context(ts_us: i64, turn: &str) -> String {
    derive(ts_us, &format!("{turn}:context"))
}

pub fn system(start: i64, context: &str, index: usize) -> String {
    derive(start, &format!("{context}:section:system:{index}"))
}

pub fn tools(start: i64, context: &str) -> String {
    derive(start, &format!("{context}:section:tools"))
}

pub fn provider_context(start: i64, context: &str) -> String {
    derive(start, &format!("{context}:section:provider-context"))
}

pub fn request_run(
    ts_us: i64,
    exchange: &str,
    position: i64,
    run_index: usize,
    kind: &str,
    hash: &str,
) -> String {
    derive(
        ts_us,
        &format!("{exchange}:step:{position}:{run_index}:{kind}:{hash}"),
    )
}

pub fn block(ts_us: i64, exchange: &str, position: i64, index: usize, hash: &str) -> String {
    derive(
        ts_us,
        &format!("{exchange}:block:{position}:{index}:{hash}"),
    )
}

pub fn request_call(ts_us: i64, exchange: &str, position: i64, index: i64, hash: &str) -> String {
    derive(ts_us, &format!("{exchange}:call:{position}:{index}:{hash}"))
}

pub fn response(ts_us: i64, exchange: &str, index: usize, kind: &str, hash: &str) -> String {
    derive(ts_us, &format!("{exchange}:section:{index}:{kind}:{hash}"))
}

pub fn entry(start: i64, turn: &str, index: usize, hash: &str) -> String {
    derive(start, &format!("{turn}:entry:{index}:{hash}"))
}

pub(super) fn issue(
    ts_us: i64,
    exchange: &str,
    source: &str,
    ordinal: usize,
    stage: &str,
    kind: &str,
    index: usize,
) -> String {
    derive(
        ts_us,
        &format!("issue:{exchange}:{source}:{ordinal}:{stage}:{kind}:{index}"),
    )
}
