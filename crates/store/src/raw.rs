pub(crate) mod append;
#[cfg(test)]
mod tests;
mod validation;

use std::collections::BTreeMap;
use std::fmt;
use std::io::{self, Write};
use std::path::Path;
use std::str::FromStr;

use anyhow::{Context, Result, bail, ensure};
use rusqlite::{Connection, Row};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::{Uuid, Variant, Version};

use crate::{read_blob, schema};

pub const REQUEST_STARTED: &str = "raw_request_started";
pub const REQUEST_CHUNK: &str = "raw_request_chunk";
pub const REQUEST_COMPLETE: &str = "raw_request_complete";
pub const RESPONSE_STARTED: &str = "raw_response_started";
pub const RESPONSE_CHUNK: &str = "raw_response_chunk";
pub const COMPLETED: &str = "raw_completed";
pub const FAILED: &str = "raw_failed";

#[derive(Debug, Serialize)]
pub struct RawEvent {
    pub event_id: String,
    pub exchange_id: String,
    pub sequence: u64,
    pub ts_us: i64,
    #[serde(rename = "type")]
    pub type_name: String,
    pub payload: Value,
    pub blobs: BTreeMap<String, String>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub enum RawHeaderValue {
    Text(String),
    Octets(Vec<u8>),
}

#[derive(Debug)]
pub struct RawContentHeaders {
    pub content_type: Option<RawHeaderValue>,
    pub content_encoding: Vec<RawHeaderValue>,
    pub content_length: Option<u64>,
}

#[derive(Debug)]
pub struct RawExchangeSummary {
    pub exchange_id: String,
    pub started_ts_us: i64,
    pub method: String,
    pub path: Option<String>,
    pub outcome: RawOutcome,
    pub provider_status: Option<u16>,
    pub request_bytes: u64,
    pub response_bytes: u64,
    pub request_complete: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub enum RawOutcome {
    Interrupted,
    Completed,
    Failed {
        cause: String,
        proxy_status: Option<u16>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RawDirection {
    Request,
    Response,
}

impl FromStr for RawDirection {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> Result<Self> {
        match value {
            "request" => Ok(Self::Request),
            "response" => Ok(Self::Response),
            _ => bail!("expected request or response"),
        }
    }
}

impl fmt::Display for RawDirection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Request => "request",
            Self::Response => "response",
        })
    }
}

pub(super) fn validate_exchange_id(id: Uuid) -> Result<()> {
    ensure!(
        id.get_variant() == Variant::RFC4122 && id.get_version() == Some(Version::SortRand),
        "raw capture requires a UUIDv7 exchange ID"
    );
    Ok(())
}

pub fn parse_exchange_id(text: &str) -> Result<Uuid> {
    let id = Uuid::parse_str(text).context("invalid exchange ID")?;
    validate_exchange_id(id)?;
    Ok(id)
}

pub(super) fn event_id(exchange_id: &str, sequence: u64) -> String {
    format!("{exchange_id}:{sequence:020}")
}

fn snapshot<T>(root: &Path, read: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
    let mut db = schema::reader(&root.join("store.db"))?;
    let tx = db.transaction()?;
    schema::check(&tx)?;
    read(&tx)
}

pub fn list_raw_exchanges(root: impl AsRef<Path>, limit: i64) -> Result<Vec<RawExchangeSummary>> {
    ensure!(limit > 0, "exchange limit must be positive");
    snapshot(root.as_ref(), |db| {
        let mut statement = db.prepare(
            "SELECT DISTINCT exchange_id FROM event ORDER BY exchange_id COLLATE BINARY DESC",
        )?;
        let ids = statement.query_map([], |row| row.get::<_, String>(0))?;
        let mut summaries = Vec::new();
        for id in ids {
            let id = id?;
            ensure!(
                parse_exchange_id(&id)?.to_string() == id,
                "noncanonical exchange ID"
            );
            let summary = scan(db, &id, |_, _, _| Ok(()))?;
            if (summaries.len() as i64) < limit {
                summaries.push(summary);
            }
        }
        Ok(summaries)
    })
}

pub fn raw_exchange_events(root: impl AsRef<Path>, id: Uuid) -> Result<Vec<RawEvent>> {
    validate_exchange_id(id)?;
    snapshot(root.as_ref(), |db| {
        let mut events = Vec::new();
        scan(db, &id.to_string(), |event, _, _| {
            events.push(event);
            Ok(())
        })?;
        Ok(events)
    })
}

/// Returns whether the selected body is complete. A write error can leave a
/// prefix in the destination, even though all chunks passed verification.
pub fn write_raw_exchange_content(
    root: impl AsRef<Path>,
    id: Uuid,
    direction: RawDirection,
    allow_partial: bool,
    output: impl Write,
) -> Result<bool> {
    write_raw_exchange_content_with(
        root,
        id,
        direction,
        allow_partial,
        output,
        |_, _, _, destination| Ok(Box::new(destination)),
    )
}

pub trait ContentWriter: Write {
    fn finish(self: Box<Self>) -> io::Result<()>;
}

impl ContentWriter for &mut dyn Write {
    fn finish(self: Box<Self>) -> io::Result<()> {
        Ok(())
    }
}

/// The factory wraps a sink on the verification pass and the caller's
/// destination on the output pass. Both passes see the same exchange snapshot.
pub fn write_raw_exchange_content_with(
    root: impl AsRef<Path>,
    id: Uuid,
    direction: RawDirection,
    allow_partial: bool,
    mut output: impl Write,
    mut factory: impl for<'a> FnMut(
        &str,
        Option<u16>,
        &RawContentHeaders,
        &'a mut dyn Write,
    ) -> Result<Box<dyn ContentWriter + 'a>>,
) -> Result<bool> {
    validate_exchange_id(id)?;
    let root = root.as_ref();
    let id = id.to_string();
    let (start_type, chunk_type) = match direction {
        RawDirection::Request => (REQUEST_STARTED, REQUEST_CHUNK),
        RawDirection::Response => (RESPONSE_STARTED, RESPONSE_CHUNK),
    };
    snapshot(root, |db| {
        let mut copy = |destination: &mut dyn Write, verifying: bool| {
            let mut destination = Some(destination);
            let mut writer = None;
            // An incomplete capture without partial opt-in takes precedence
            // over decoder errors found before the terminal event.
            let mut deferred_error = None;
            let summary = scan(db, &id, |event, summary, headers| {
                let result = if event.type_name == start_type {
                    factory(
                        &summary.method,
                        summary.provider_status,
                        &headers.context("missing content headers")?,
                        destination.take().context("duplicate body start")?,
                    )
                    .map(|created| writer = Some(created))
                } else if event.type_name == chunk_type {
                    let bytes = read_blob(db, root, &event.blobs["chunk"])?;
                    ensure!(
                        event.payload["bytes"] == bytes.len(),
                        "chunk length mismatch"
                    );
                    if deferred_error.is_some() {
                        return Ok(());
                    }
                    writer
                        .as_mut()
                        .context("chunk before body start")?
                        .write_all(&bytes)
                        .context("writing exchange content")
                } else {
                    return Ok(());
                };
                if verifying && !allow_partial {
                    deferred_error = result.err();
                    Ok(())
                } else {
                    result
                }
            })?;
            let complete = match direction {
                RawDirection::Request => summary.request_complete,
                RawDirection::Response => summary.outcome == RawOutcome::Completed,
            };
            ensure!(
                complete || allow_partial,
                "exchange {id} {direction} body is incomplete"
            );
            if let Some(error) = deferred_error {
                return Err(error);
            }
            if let Some(writer) = writer {
                writer.finish().context("finishing exchange content")?;
            }
            Ok(complete)
        };
        copy(&mut io::sink(), true)?;
        copy(&mut output, false)
    })
}

fn scan(
    db: &Connection,
    id: &str,
    mut visit: impl FnMut(RawEvent, &RawExchangeSummary, Option<RawContentHeaders>) -> Result<()>,
) -> Result<RawExchangeSummary> {
    // The primary key streams in sequence order. Check the exchange index too,
    // so a malformed key outside that range cannot silently shorten the body.
    let count: i64 = db
        .prepare_cached("SELECT count(*) FROM event WHERE exchange_id = ?1")?
        .query_row([id], |row| row.get(0))?;
    ensure!(count > 0, "exchange {id} not found");
    let mut statement = db.prepare_cached(
        "SELECT event_id, exchange_id, ts_us, type, payload, blobs FROM event
         WHERE event_id BETWEEN ?1 AND ?2 ORDER BY event_id COLLATE BINARY",
    )?;
    let mut rows = statement.query([event_id(id, 0), event_id(id, u64::MAX)])?;
    let first = rows
        .next()?
        .with_context(|| format!("invalid event IDs in exchange {id}"))?;
    let start = RawEvent::from_row(first, id, 0)?;
    let (mut summary, headers) = RawExchangeSummary::start(&start)?;
    visit(start, &summary, Some(headers))?;
    let mut sequence = 1;
    while let Some(row) = rows.next()? {
        let event = RawEvent::from_row(row, id, sequence)?;
        let headers = summary
            .observe(&event)
            .with_context(|| format!("invalid event {}", event.event_id))?;
        visit(event, &summary, headers)?;
        sequence += 1;
    }
    ensure!(
        sequence == count as u64,
        "invalid event count for exchange {id}"
    );
    Ok(summary)
}

impl RawEvent {
    fn from_row(row: &Row<'_>, id: &str, sequence: u64) -> Result<Self> {
        let key: String = row.get("event_id")?;
        let payload: Value = serde_json::from_str(row.get_ref("payload")?.as_str()?)?;
        ensure!(
            row.get_ref("exchange_id")?.as_str()? == id
                && key == event_id(id, sequence)
                && payload["sequence"].as_u64() == Some(sequence),
            "expected sequence {sequence} in exchange {id}"
        );
        Ok(Self {
            event_id: key,
            exchange_id: id.to_owned(),
            sequence,
            ts_us: row.get("ts_us")?,
            type_name: row.get("type")?,
            payload,
            blobs: serde_json::from_str(row.get_ref("blobs")?.as_str()?)?,
        })
    }
}
