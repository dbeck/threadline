use std::path::Path;

use anyhow::{Result, ensure};

use crate::schema;
use crate::step::validate_id;

#[derive(Debug, PartialEq, Eq)]
pub struct SessionSummary {
    pub session_id: String,
    pub started_ts_us: i64,
    pub last_request_ts_us: i64,
    pub turns: i64,
}

/// List recorded sessions, latest start first.
pub fn list_sessions(root: impl AsRef<Path>, limit: i64) -> Result<Vec<SessionSummary>> {
    ensure!(limit > 0, "session limit must be positive");
    let db = schema::open_read_only(&root.as_ref().join("store.db"))?;
    let mut statement = db.prepare(
        "SELECT session_id, started_ts_us, last_ts_us,
                (SELECT count(*) FROM turn WHERE turn.session_id = session.session_id) AS turns
         FROM session ORDER BY started_ts_us DESC, session_id ASC LIMIT ?1",
    )?;
    let mut rows = statement.query([limit])?;
    let mut sessions = Vec::new();
    while let Some(row) = rows.next()? {
        let session_id: String = row.get("session_id")?;
        validate_id(&session_id, "session ID")?;
        sessions.push(SessionSummary {
            session_id,
            started_ts_us: row.get("started_ts_us")?,
            last_request_ts_us: row.get("last_ts_us")?,
            turns: row.get("turns")?,
        });
    }
    Ok(sessions)
}
