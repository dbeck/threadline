use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use serde_json::value::{RawValue, to_raw_value};
use sha2::{Digest, Sha256};

use super::{ConversationTracker, ParsedEvent, input::BlobReferences};
use crate::{Store, raw};

pub(super) const INTERVAL: Duration = Duration::from_secs(30);

#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct EmptyMap {}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Checkpoint<'a> {
    parser_version: u32,
    tracker_version: u32,
    #[serde(borrow)]
    tracker: &'a RawValue,
    checksum: [u8; 32],
    provider_blocks: EmptyMap,
}

// Bind the covered position to the exact bytes written, independent of map iteration order.
fn checksum(position: i64, tracker: &RawValue) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(position.to_le_bytes());
    digest.update(tracker.get());
    digest.finalize().into()
}

fn encode(position: i64, tracker: &ConversationTracker) -> Result<Vec<u8>> {
    let tracker = to_raw_value(tracker)?;
    Ok(serde_json::to_vec(&Checkpoint {
        parser_version: 1,
        tracker_version: 1,
        tracker: &tracker,
        checksum: checksum(position, &tracker),
        provider_blocks: EmptyMap::default(),
    })?)
}

pub(crate) fn initial_state() -> Result<Vec<u8>> {
    encode(0, &ConversationTracker::default())
}

pub(super) fn save(db: &Connection, tracker: &ConversationTracker, position: i64) -> Result<()> {
    let state = encode(position, tracker)?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_micros();
    let saved = db.execute(
        "UPDATE checkpoint SET last_change_seq=?1, ts_us=?2, state=?3 WHERE id=1 AND format=1",
        params![position, i64::try_from(now)?, state],
    )?;
    ensure!(saved == 1, "missing conversation checkpoint");
    Ok(())
}

pub(super) fn load(db: &Connection) -> Result<(ConversationTracker, i64)> {
    let (position, bytes): (i64, Vec<u8>) = db.query_row(
        "SELECT last_change_seq, state FROM checkpoint WHERE id=1 AND format=1",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let saved: Checkpoint =
        serde_json::from_slice(&bytes).context("invalid conversation checkpoint")?;
    ensure!(
        saved.parser_version == 1
            && saved.tracker_version == 1
            && saved.checksum == checksum(position, saved.tracker),
        "incompatible or damaged conversation checkpoint"
    );
    let mut tracker: ConversationTracker = serde_json::from_str(saved.tracker.get())?;
    tracker.resume_start_order();
    Ok((tracker, position))
}

fn verify_content(
    store: &Store,
    refs: BlobReferences<'_>,
    sizes: &mut HashMap<String, i64>,
) -> Result<()> {
    for (hash, expected) in refs.0 {
        let size = match sizes.get(hash) {
            Some(size) => *size,
            None => {
                let size = store.get(hash)?.len() as i64;
                sizes.insert(hash.to_owned(), size);
                size
            }
        };
        ensure!(
            expected.is_none_or(|n| n == size),
            "incorrect content length for {hash}"
        );
    }
    Ok(())
}

fn interrupted(
    db: &Connection,
    exchange: &str,
    id: &str,
    time: i64,
    recovery: bool,
) -> Result<bool> {
    let (stage, kind): (String, String) = db
        .query_row(
            "SELECT stage, kind FROM capture_issue WHERE issue_id=?1 AND exchange_id=?2 AND ts_us=?3",
            params![id, exchange, time],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .context("missing capture issue")?;
    ensure!(
        !recovery || (stage == "recovery" && kind == "interrupted"),
        "invalid recovery issue"
    );
    ensure!(
        matches!(
            kind.as_str(),
            "interrupted" | "unparsed" | "ambiguous" | "unresolved"
        ),
        "invalid issue kind"
    );
    Ok(kind == "interrupted")
}

pub(super) fn replay(
    store: &Store,
    tracker: &mut ConversationTracker,
    mut position: i64,
) -> Result<i64> {
    let db = &store.db;
    let mut verified = HashMap::new();
    verify_content(store, tracker.checkpoint_references()?, &mut verified)?;
    let mut changes = db.prepare(
        "SELECT change_seq, source_key, exchange_id, parser_version, tracker_version, inputs_json
         FROM parsed_change WHERE change_seq > ?1 ORDER BY change_seq",
    )?;
    let mut rows = changes.query([position])?;
    while let Some(row) = rows.next()? {
        let seq: i64 = row.get(0)?;
        ensure!(
            seq == position + 1,
            "missing parsed change after {position}"
        );
        ensure!(
            row.get::<_, i64>(3)? == 1 && row.get::<_, i64>(4)? == 1,
            "unsupported parsed change version at {seq}"
        );
        let source: String = row.get(1)?;
        let exchange: String = row.get(2)?;
        raw::parse_exchange_id(&exchange)?;
        let json = row.get_ref(5)?.as_str()?;
        let inputs: Vec<ParsedEvent> =
            serde_json::from_str(json).with_context(|| format!("invalid parsed change {seq}"))?;
        ensure!(!inputs.is_empty(), "empty parsed change {seq}");
        let recovery = source == format!("recovery:{exchange}");
        if recovery {
            ensure!(
                matches!(inputs.as_slice(), [ParsedEvent::CaptureIssue { .. }]),
                "invalid recovery change {seq}"
            );
        } else {
            let sequence = source.rsplit_once(':').and_then(|(_, n)| n.parse().ok());
            ensure!(
                sequence.is_some_and(|n| source == raw::event_id(&exchange, n)),
                "invalid source for change {seq}"
            );
        }
        let mut refs = BlobReferences::default();
        for input in &inputs {
            input.check(&mut refs)?;
        }
        verify_content(store, refs, &mut verified)?;
        tracker
            .apply(
                &exchange,
                &inputs,
                |id, time| interrupted(db, &exchange, id, time, recovery),
                |hash| Ok(String::from_utf8(store.get(hash)?)?),
            )
            .with_context(|| format!("replaying {source} at change {seq}"))?;
        position = seq;
    }
    // Only check totals after replay. Adoption can change the owner of an earlier step.
    let counts = db.query_row(
        "SELECT (SELECT count(*) FROM session), (SELECT count(*) FROM turn), (SELECT count(*) FROM step)",
        [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    ensure!(
        tracker.model_counts() == counts,
        "incomplete conversation model or parsed evidence"
    );
    Ok(position)
}
