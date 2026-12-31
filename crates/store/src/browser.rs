//! The queries behind the pages of the captured-data browser.

use std::path::Path;

use anyhow::{Context, Result, ensure};
use rusqlite::{OptionalExtension, Params, Row, Transaction, params};

pub use crate::conversation::{SessionGroup, SessionRow, TurnRow};

use crate::stats::{StoreStats, read_store_stats};
use crate::usage::{Responses, UsageTotals, read_usage};
use crate::{blobs, indexed_size, schema};

const SESSION_COLUMNS: &str = "session_id, harness_id, group_session_id, group_device_id,
    group_account_uuid, harness_role, cache_retention, started_ts_us, last_ts_us";

// A group is listed as its earliest main session. A subagent without a main
// session is listed on its own.
const LISTED: &str = "(group_session_id IS NULL
    OR harness_role = 'main' AND session_id = (
        SELECT session_id FROM session AS main
        WHERE main.group_session_id = session.group_session_id
          AND main.group_device_id IS session.group_device_id
          AND main.group_account_uuid IS session.group_account_uuid
          AND main.harness_role = 'main'
        ORDER BY started_ts_us, session_id LIMIT 1)
    OR harness_role = 'subagent' AND NOT EXISTS (
        SELECT 1 FROM session AS main
        WHERE main.group_session_id = session.group_session_id
          AND main.group_device_id IS session.group_device_id
          AND main.group_account_uuid IS session.group_account_uuid
          AND main.harness_role = 'main'))";

/// A read-only view of a store in which nothing changes while a page is read.
pub struct BrowserStore<'a> {
    root: &'a Path,
    tx: Transaction<'a>,
}

pub struct SessionSummary {
    pub session: SessionRow,
    /// The other sessions of the group. Turns and usage include them.
    pub related: Vec<SessionRow>,
    pub turns: i64,
    /// Content hashes of the first user message and of the last one after it.
    pub first_user_message: Option<String>,
    pub last_user_message: Option<String>,
    pub usage: UsageTotals,
}

pub struct TurnSummary {
    pub turn: TurnRow,
    pub steps: i64,
    pub context_entries: i64,
    /// Content hash of the message that opened the turn.
    pub opening_message: Option<String>,
    pub usage: UsageTotals,
}

/// Read everything that `page` asks for from one state of the store.
pub fn read_page<T>(root: &Path, page: impl FnOnce(&BrowserStore<'_>) -> Result<T>) -> Result<T> {
    let mut db = schema::open_read_only(&root.join("store.db"))?;
    let tx = db.transaction()?;
    page(&BrowserStore { root, tx })
}

impl BrowserStore<'_> {
    pub fn root(&self) -> &Path {
        self.root
    }

    pub fn stats(&self) -> Result<StoreStats> {
        read_store_stats(&self.tx)
    }

    /// List sessions, latest start first. `after` is the start and ID of the
    /// last session on the previous page.
    pub fn sessions(&self, after: Option<(i64, &str)>, limit: i64) -> Result<Vec<SessionSummary>> {
        let user_steps = "FROM turn JOIN step USING (turn_id)
            WHERE turn.session_id = session.session_id AND turn.kind = 'work'
              AND step.kind = 'UserMessage' AND step.direction = 'request'";
        let mut statement = self.tx.prepare(&format!(
            "SELECT {SESSION_COLUMNS},
                    (SELECT content_hash {user_steps}
                     ORDER BY turn.seq, step.seq LIMIT 1) AS first_user_message,
                    (SELECT content_hash {user_steps}
                       AND step_id <> (SELECT step_id {user_steps}
                                       ORDER BY turn.seq, step.seq LIMIT 1)
                     ORDER BY turn.seq DESC, step.seq DESC LIMIT 1) AS last_user_message
             FROM session
             WHERE {LISTED} AND (?1 IS NULL OR (started_ts_us, session_id) < (?1, ?2))
             ORDER BY started_ts_us DESC, session_id DESC LIMIT ?3"
        ))?;
        let rows = statement.query_map(
            params![after.map(|(ts, _)| ts), after.map(|(_, id)| id), limit],
            |row| {
                Ok((
                    session_row(row)?,
                    row.get("first_user_message")?,
                    row.get("last_user_message")?,
                ))
            },
        )?;
        let mut sessions = Vec::new();
        for row in rows {
            let (session, first_user_message, last_user_message) = row?;
            let main = self.canonical_main(&session)?;
            let mut members = self.group_members(&session, main.as_ref())?;
            let usage = self.usage(&members)?;
            let turns = self.tx.query_row(
                "SELECT count(*) FROM turn
                 WHERE session_id IN (SELECT value FROM json_each(?1))",
                [session_ids(&members)?],
                |row| row.get(0),
            )?;
            members.retain(|member| member.session_id != session.session_id);
            sessions.push(SessionSummary {
                session,
                related: members,
                turns,
                first_user_message,
                last_user_message,
                usage,
            });
        }
        Ok(sessions)
    }

    pub fn session(&self, id: &str) -> Result<SessionRow> {
        self.tx
            .query_row(
                &format!("SELECT {SESSION_COLUMNS} FROM session WHERE session_id = ?1"),
                [id],
                session_row,
            )
            .optional()?
            .with_context(|| format!("session not found: {id}"))
    }

    /// The sessions shown together with this one. Only the canonical main
    /// session shows its whole group, and any other session shows itself.
    pub fn group_members(
        &self,
        session: &SessionRow,
        main: Option<&SessionRow>,
    ) -> Result<Vec<SessionRow>> {
        let is_main = main.is_some_and(|main| main.session_id == session.session_id);
        let Some(group) = session.group.as_ref().filter(|_| is_main) else {
            return Ok(vec![session.clone()]);
        };
        let mut statement = self.tx.prepare(&format!(
            "SELECT {SESSION_COLUMNS} FROM session
             WHERE group_session_id = ?1 AND group_device_id IS ?2 AND group_account_uuid IS ?3
             ORDER BY started_ts_us, session_id"
        ))?;
        let members = statement
            .query_map(
                params![group.session_id, group.device_id, group.account_uuid],
                session_row,
            )?
            .collect::<rusqlite::Result<_>>()?;
        Ok(members)
    }

    /// The earliest main session of the group.
    pub fn canonical_main(&self, session: &SessionRow) -> Result<Option<SessionRow>> {
        let Some(group) = &session.group else {
            return Ok(None);
        };
        let main = self
            .tx
            .query_row(
                &format!(
                    "SELECT {SESSION_COLUMNS} FROM session
                     WHERE group_session_id = ?1 AND group_device_id IS ?2
                       AND group_account_uuid IS ?3 AND harness_role = 'main'
                     ORDER BY started_ts_us, session_id LIMIT 1"
                ),
                params![group.session_id, group.device_id, group.account_uuid],
                session_row,
            )
            .optional()?;
        Ok(main)
    }

    /// Tokens and models of all responses in these sessions.
    pub fn usage(&self, sessions: &[SessionRow]) -> Result<UsageTotals> {
        read_usage(&self.tx, &Responses::Sessions(session_ids(sessions)?))
    }

    /// List the turns of one session in order, starting after a sequence
    /// number. An empty kind or status matches every turn.
    pub fn turns(
        &self,
        session_id: &str,
        after: Option<i64>,
        kind: &str,
        status: &str,
        limit: i64,
    ) -> Result<Vec<TurnSummary>> {
        self.read_turns(
            "session_id = ?1 AND (?2 IS NULL OR seq > ?2)
               AND ?3 IN ('', kind) AND ?4 IN ('', status)
             ORDER BY seq LIMIT ?5",
            params![session_id, after, kind, status, limit],
        )
    }

    /// List the turns of several sessions by start. `after` is the start and
    /// ID of the last turn on the previous page.
    pub fn group_turns(
        &self,
        members: &[SessionRow],
        after: Option<(i64, &str)>,
        kind: &str,
        status: &str,
        limit: i64,
    ) -> Result<Vec<TurnSummary>> {
        self.read_turns(
            "session_id IN (SELECT value FROM json_each(?1))
               AND (?2 IS NULL OR (started_ts_us, turn_id) > (?2, ?3))
               AND ?4 IN ('', kind) AND ?5 IN ('', status)
             ORDER BY started_ts_us, turn_id LIMIT ?6",
            params![
                session_ids(members)?,
                after.map(|(ts, _)| ts),
                after.map(|(_, id)| id),
                kind,
                status,
                limit
            ],
        )
    }

    fn read_turns(&self, selection: &str, params: impl Params) -> Result<Vec<TurnSummary>> {
        // A history turn holds earlier steps, so no message opened it.
        let mut statement = self.tx.prepare(&format!(
            "SELECT turn_id, session_id, seq, kind, status, end_reason, started_ts_us, ended_ts_us,
                    (SELECT count(*) FROM step WHERE step.turn_id = turn.turn_id) AS steps,
                    (SELECT count(*) FROM step JOIN context_entry USING (step_id)
                     WHERE step.turn_id = turn.turn_id) AS context_entries,
                    (SELECT content_hash FROM step
                     WHERE step.turn_id = turn.turn_id AND turn.kind <> 'history'
                       AND step.kind IN ('UserMessage', 'CompactionSummary')
                       AND direction = 'request'
                     ORDER BY step.seq LIMIT 1) AS opening_message
             FROM turn WHERE {selection}"
        ))?;
        let rows = statement.query_map(params, |row| {
            Ok((
                turn_row(row)?,
                row.get("steps")?,
                row.get("context_entries")?,
                row.get("opening_message")?,
            ))
        })?;
        let mut turns = Vec::new();
        for row in rows {
            let (turn, steps, context_entries, opening_message) = row?;
            let usage = read_usage(&self.tx, &Responses::Turn(&turn.turn_id))?;
            turns.push(TurnSummary {
                turn,
                steps,
                context_entries,
                opening_message,
                usage,
            });
        }
        Ok(turns)
    }

    /// The verified text stored under a hash. Longer text is an error and is not read.
    pub fn text_content(&self, hash: &str, max_bytes: i64) -> Result<String> {
        let relative = blobs::relative_path(hash)?;
        let size = indexed_size(&self.tx, hash, &relative)?
            .with_context(|| format!("unregistered blob {hash}"))?;
        ensure!(size <= max_bytes, "blob {hash} is too long to display");
        let bytes = blobs::read(&self.root.join("blobs").join(relative), hash, size)?;
        Ok(String::from_utf8(bytes)?)
    }
}

fn session_ids(sessions: &[SessionRow]) -> Result<String> {
    let ids: Vec<_> = sessions.iter().map(|session| &session.session_id).collect();
    Ok(serde_json::to_string(&ids)?)
}

fn session_row(row: &Row<'_>) -> rusqlite::Result<SessionRow> {
    let group = match row.get("group_session_id")? {
        Some(session_id) => Some(SessionGroup {
            session_id,
            device_id: row.get("group_device_id")?,
            account_uuid: row.get("group_account_uuid")?,
            role: row.get("harness_role")?,
        }),
        None => None,
    };
    Ok(SessionRow {
        session_id: row.get("session_id")?,
        harness_id: row.get("harness_id")?,
        group,
        cache_retention: row.get("cache_retention")?,
        started_ts_us: row.get("started_ts_us")?,
        last_ts_us: row.get("last_ts_us")?,
    })
}

fn turn_row(row: &Row<'_>) -> rusqlite::Result<TurnRow> {
    Ok(TurnRow {
        turn_id: row.get("turn_id")?,
        session_id: row.get("session_id")?,
        seq: row.get("seq")?,
        kind: row.get("kind")?,
        status: row.get("status")?,
        end_reason: row.get("end_reason")?,
        started_ts_us: row.get("started_ts_us")?,
        ended_ts_us: row.get("ended_ts_us")?,
    })
}

#[test]
fn a_change_committed_while_a_page_is_read_is_not_visible() -> Result<()> {
    let dir = tempfile::tempdir()?;
    drop(crate::Store::open(dir.path())?);
    let writer = rusqlite::Connection::open(dir.path().join("store.db"))?;
    let list = |store: &BrowserStore<'_>| Ok(store.sessions(None, 50)?.len());
    let read = |store: &BrowserStore<'_>| {
        assert_eq!(store.stats()?.sessions, 0);
        writer.execute(
            "INSERT INTO session(session_id, started_ts_us, last_ts_us) VALUES ('s', 1, 1)",
            [],
        )?;
        list(store)
    };
    assert_eq!(read_page(dir.path(), read)?, 0);
    assert_eq!(read_page(dir.path(), list)?, 1);
    Ok(())
}
