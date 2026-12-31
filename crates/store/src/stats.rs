use std::path::Path;

use anyhow::{Context, Result};
use rusqlite::{OptionalExtension, Transaction};

use crate::schema;
use crate::step::validate_id;
use crate::usage::{Responses, UsageTotals, read_usage};

#[derive(Debug, PartialEq, Eq)]
pub struct StoreStats {
    pub sessions: i64,
    pub sections: i64,
    pub context_entries: i64,
    pub blobs: i64,
    pub blob_bytes: i64,
    /// Transport events, which are recorded only with raw content.
    pub events: i64,
    pub last_event_ts_us: Option<i64>,
    pub counts: ConversationCounts,
    pub usage: UsageTotals,
}

#[derive(Debug, PartialEq, Eq)]
pub struct SessionStats {
    pub counts: ConversationCounts,
    pub usage: UsageTotals,
}

/// Tools that the provider runs itself are not counted.
#[derive(Debug, PartialEq, Eq)]
pub struct ConversationCounts {
    pub turns: i64,
    pub steps: i64,
    pub tool_calls: i64,
    /// A call counts once for each opening context that lists it.
    pub recalled_tool_calls: i64,
    pub tool_results: i64,
}

pub fn store_stats(root: impl AsRef<Path>) -> Result<StoreStats> {
    let mut db = schema::open_read_only(&root.as_ref().join("store.db"))?;
    read_store_stats(&db.transaction()?)
}

pub(super) fn read_store_stats(tx: &Transaction<'_>) -> Result<StoreStats> {
    let counts = read_counts(tx, None)?;
    let usage = read_usage(tx, &Responses::All)?;
    let stats = tx.query_row(
        "SELECT (SELECT count(*) FROM session) AS sessions,
                (SELECT count(*) FROM section) AS sections,
                (SELECT count(*) FROM context_entry) AS context_entries,
                (SELECT count(*) FROM event) AS events,
                (SELECT max(ts_us) FROM event) AS last_event_ts_us,
                count(*) AS blobs, coalesce(sum(bytes), 0) AS blob_bytes
         FROM blob",
        [],
        |row| {
            Ok(StoreStats {
                sessions: row.get("sessions")?,
                sections: row.get("sections")?,
                context_entries: row.get("context_entries")?,
                blobs: row.get("blobs")?,
                blob_bytes: row.get("blob_bytes")?,
                events: row.get("events")?,
                last_event_ts_us: row.get("last_event_ts_us")?,
                counts,
                usage,
            })
        },
    )?;
    Ok(stats)
}

pub fn session_stats(root: impl AsRef<Path>, session_id: &str) -> Result<SessionStats> {
    validate_id(session_id, "session ID")?;
    let mut db = schema::open_read_only(&root.as_ref().join("store.db"))?;
    let tx = db.transaction()?;
    tx.query_row(
        "SELECT 1 FROM session WHERE session_id = ?1",
        [session_id],
        |_| Ok(()),
    )
    .optional()?
    .with_context(|| format!("no recorded session matches {session_id}"))?;
    Ok(SessionStats {
        counts: read_counts(&tx, Some(session_id))?,
        usage: read_usage(&tx, &Responses::Session(session_id))?,
    })
}

fn read_counts(tx: &Transaction<'_>, session_id: Option<&str>) -> Result<ConversationCounts> {
    let counts = tx.query_row(
        "SELECT (SELECT count(*) FROM turn WHERE ?1 IS NULL OR session_id = ?1) AS turns,
                count(*) AS steps,
                count(*) FILTER (WHERE kind = 'ToolCall' AND direction = 'response') AS tool_calls,
                (SELECT count(*) FROM context_entry AS entry JOIN step USING (step_id)
                 WHERE entry.kind = 'ToolCall' AND (?1 IS NULL OR session_id = ?1)) AS recalled,
                count(*) FILTER (WHERE kind = 'ToolResult') AS tool_results
         FROM step WHERE ?1 IS NULL OR session_id = ?1",
        [session_id],
        |row| {
            Ok(ConversationCounts {
                turns: row.get("turns")?,
                steps: row.get("steps")?,
                tool_calls: row.get("tool_calls")?,
                recalled_tool_calls: row.get("recalled")?,
                tool_results: row.get("tool_results")?,
            })
        },
    )?;
    Ok(counts)
}
