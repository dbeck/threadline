pub(crate) mod details;

use std::path::Path;

use anyhow::{Result, ensure};
use rusqlite::{Row, params};

use crate::schema;

#[derive(Debug)]
pub struct TurnSummary {
    pub turn_id: String,
    pub session_id: String,
    pub seq: i64,
    pub kind: String,
    pub status: String,
}

pub fn list_turns(
    root: impl AsRef<Path>,
    session_id: Option<&str>,
    kind: Option<&str>,
    status: Option<&str>,
    limit: i64,
) -> Result<Vec<TurnSummary>> {
    ensure!(limit > 0, "turn limit must be positive");
    let mut db = schema::open_read_only(&root.as_ref().join("store.db"))?;
    let tx = db.transaction()?;
    let mut statement = tx.prepare(
        "SELECT turn_id, session_id, seq, kind, status FROM turn
         WHERE (?1 IS NULL OR session_id = ?1) AND (?2 IS NULL OR kind = ?2)
           AND (?3 IS NULL OR status = ?3)
         ORDER BY started_ts_us DESC, turn_id ASC LIMIT ?4",
    )?;
    let mut rows = statement.query(params![session_id, kind, status, limit])?;
    let mut turns = Vec::new();
    while let Some(row) = rows.next()? {
        turns.push(turn_summary(row)?);
    }
    Ok(turns)
}

fn turn_summary(row: &Row<'_>) -> Result<TurnSummary> {
    Ok(TurnSummary {
        turn_id: text_field(row, "turn_id")?,
        session_id: text_field(row, "session_id")?,
        seq: row.get("seq")?,
        kind: text_field(row, "kind")?,
        status: text_field(row, "status")?,
    })
}

fn text_field(row: &Row<'_>, name: &str) -> Result<String> {
    let value: String = row.get(name)?;
    ensure!(
        !value.is_empty() && !value.contains(char::is_control),
        "invalid turn field {name}"
    );
    Ok(value)
}
