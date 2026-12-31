//! The queries behind the pages of the captured-data browser.

use std::fs::File;
use std::io::Read;
use std::path::Path;

use anyhow::{Context, Result};
use rusqlite::{OptionalExtension, Params, Row, Transaction, params};

pub use crate::conversation::{SessionGroup, SessionRow, StepRow, TurnRow};

use crate::context::{ContextEntry, context_entries};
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

    pub fn turn(&self, id: &str) -> Result<TurnSummary> {
        self.read_turns("turn_id = ?1", [id])?
            .pop()
            .with_context(|| format!("turn not found: {id}"))
    }

    /// List the steps of a turn in order, starting after a sequence number. An
    /// empty kind or direction matches every step. A result is left out if its
    /// call is in the same turn and matches too, because it is shown there.
    pub fn steps(
        &self,
        turn_id: &str,
        after: Option<i64>,
        kind: &str,
        direction: &str,
        limit: i64,
    ) -> Result<Vec<StepRow>> {
        self.read_steps(
            "turn_id = ?1 AND (?2 IS NULL OR seq > ?2)
               AND ?3 IN ('', kind) AND ?4 IN ('', direction)
               AND NOT EXISTS (
                   SELECT 1 FROM step AS call
                   WHERE call.step_id = step.parent_id AND call.turn_id = step.turn_id
                     AND call.kind IN ('ToolCall', 'ProviderToolCall')
                     AND ?3 IN ('', call.kind) AND ?4 IN ('', call.direction))
             ORDER BY seq LIMIT ?5",
            params![turn_id, after, kind, direction, limit],
        )
    }

    pub fn step(&self, id: &str) -> Result<StepRow> {
        self.read_steps("step_id = ?1", [id])?
            .pop()
            .with_context(|| format!("step not found: {id}"))
    }

    /// The results of these calls in any turn of their session.
    pub fn results(&self, session_id: &str, calls: &[&str]) -> Result<Vec<StepRow>> {
        if calls.is_empty() {
            return Ok(Vec::new());
        }
        self.read_steps(
            "turn_id IN (SELECT turn_id FROM turn WHERE session_id = ?1)
               AND parent_id IN (SELECT value FROM json_each(?2))
             ORDER BY ts_us, seq",
            [session_id, &serde_json::to_string(calls)?],
        )
    }

    fn read_steps(&self, selection: &str, params: impl Params) -> Result<Vec<StepRow>> {
        let mut statement = self
            .tx
            .prepare(&format!("SELECT * FROM step WHERE {selection}"))?;
        let steps = statement
            .query_map(params, step_row)?
            .collect::<rusqlite::Result<_>>()?;
        Ok(steps)
    }

    /// The first user agent recorded in a session. Only requests have one.
    pub fn user_agent(&self, session_id: &str) -> Result<Option<String>> {
        let user_agent = self
            .tx
            .query_row(
                "SELECT user_agent FROM step
                 WHERE turn_id IN (SELECT turn_id FROM turn WHERE session_id = ?1)
                   AND user_agent IS NOT NULL
                 ORDER BY ts_us, seq LIMIT 1",
                [session_id],
                |row| row.get(0),
            )
            .optional()?;
        Ok(user_agent)
    }

    /// Content hashes of the opaque thinking in a turn.
    pub fn opaque_thinking(&self, turn_id: &str) -> Result<Vec<String>> {
        self.read_hashes(
            "SELECT content_hash FROM step
             WHERE turn_id = ?1 AND kind = 'OpaqueThinking' AND content_hash IS NOT NULL
             ORDER BY seq",
            turn_id,
        )
    }

    /// Content hashes of the opaque thinking that an opening context recalls.
    pub fn recalled_opaque_thinking(&self, context_step_id: &str) -> Result<Vec<String>> {
        self.read_hashes(
            "SELECT content_hash FROM context_entry
             WHERE step_id = ?1 AND kind = 'OpaqueThinking' ORDER BY position",
            context_step_id,
        )
    }

    fn read_hashes(&self, sql: &str, id: &str) -> Result<Vec<String>> {
        let mut statement = self.tx.prepare(sql)?;
        let hashes = statement
            .query_map([id], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        Ok(hashes)
    }

    /// The first entries of an opening context.
    pub fn context_entries(&self, context_step_id: &str, limit: i64) -> Result<Vec<ContextEntry>> {
        context_entries(&self.tx, context_step_id, Some(limit))
    }

    pub fn context_entry_count(&self, context_step_id: &str) -> Result<i64> {
        let count = self.tx.query_row(
            "SELECT count(*) FROM context_entry WHERE step_id = ?1",
            [context_step_id],
            |row| row.get(0),
        )?;
        Ok(count)
    }

    /// The start of a text without checking its hash, which would read the
    /// whole file. Content that is not UTF-8 has no preview.
    pub fn preview(&self, hash: &str, max_bytes: u64) -> Result<Option<String>> {
        let path = self.root.join("blobs").join(blobs::relative_path(hash)?);
        let mut bytes = Vec::new();
        File::open(path)
            .and_then(|file| file.take(max_bytes).read_to_end(&mut bytes))
            .with_context(|| format!("read blob {hash}"))?;
        if let Err(error) = std::str::from_utf8(&bytes) {
            // The limit can cut the last character.
            if error.error_len().is_some() {
                return Ok(None);
            }
            bytes.truncate(error.valid_up_to());
        }
        Ok(String::from_utf8(bytes).ok())
    }

    /// The verified text stored under a hash, or `None` if it is longer than the limit.
    pub fn text_content(&self, hash: &str, max_bytes: i64) -> Result<Option<String>> {
        let relative = blobs::relative_path(hash)?;
        let size = indexed_size(&self.tx, hash, &relative)?
            .with_context(|| format!("unregistered blob {hash}"))?;
        if size > max_bytes {
            return Ok(None);
        }
        let bytes = blobs::read(&self.root.join("blobs").join(relative), hash, size)?;
        let text = String::from_utf8(bytes).with_context(|| format!("read blob {hash}"))?;
        Ok(Some(text))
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

fn step_row(row: &Row<'_>) -> rusqlite::Result<StepRow> {
    Ok(StepRow {
        step_id: row.get("step_id")?,
        turn_id: row.get("turn_id")?,
        session_id: row.get("session_id")?,
        seq: row.get("seq")?,
        kind: row.get("kind")?,
        direction: row.get("direction")?,
        parent_id: row.get("parent_id")?,
        content_hash: row.get("content_hash")?,
        bytes: row.get("bytes")?,
        ts_us: row.get("ts_us")?,
        position: row.get("position")?,
        provider_id: row.get("provider_id")?,
        provider_index: row.get("provider_index")?,
        call_id: row.get("call_id")?,
        finish_reason: row.get("finish_reason")?,
        response_id: row.get("response_id")?,
        response_created: row.get("response_created")?,
        served_model: row.get("served_model")?,
        prompt_tokens: row.get("prompt_tokens")?,
        completion_tokens: row.get("completion_tokens")?,
        total_tokens: row.get("total_tokens")?,
        reasoning_tokens: row.get("reasoning_tokens")?,
        cached_tokens: row.get("cached_tokens")?,
        cache_write_tokens: row.get("cache_write_tokens")?,
        cache_write_5m_tokens: row.get("cache_write_5m_tokens")?,
        cache_write_1h_tokens: row.get("cache_write_1h_tokens")?,
        provider_type: row.get("provider_type")?,
        user_agent: row.get("user_agent")?,
        sdk_fingerprint: row.get("sdk_fingerprint")?,
        retry_count: row.get("retry_count")?,
        requested_model: row.get("requested_model")?,
        provider_request_id: row.get("provider_request_id")?,
        lb_request_id: row.get("lb_request_id")?,
        provider_receive_time: row.get("provider_receive_time")?,
        provenance: row.get("provenance")?,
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
