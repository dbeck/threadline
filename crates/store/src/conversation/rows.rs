use anyhow::{Result, ensure};
use rusqlite::params;
use serde::Serialize;

use super::input::{BlobReferences, SessionGroup};

#[derive(Clone, Debug, Default)]
pub struct SessionRow {
    pub session_id: String,
    pub harness_id: Option<String>,
    pub group: Option<SessionGroup>,
    pub cache_retention: Option<String>,
    pub started_ts_us: i64,
    pub last_ts_us: i64,
}

#[derive(Debug, Default, Serialize)]
pub struct TurnRow {
    pub turn_id: String,
    pub session_id: String,
    pub seq: i64,
    pub kind: String,
    pub status: String,
    pub end_reason: Option<String>,
    pub started_ts_us: i64,
    pub ended_ts_us: Option<i64>,
}

#[derive(Debug, Default, Serialize)]
pub struct StepRow {
    pub step_id: String,
    pub turn_id: Option<String>,
    pub session_id: String,
    pub seq: Option<i64>,
    pub kind: String,
    pub direction: String,
    pub parent_id: Option<String>,
    pub content_hash: Option<String>,
    pub bytes: Option<i64>,
    pub ts_us: i64,
    pub position: Option<i64>,
    pub provider_id: Option<String>,
    pub provider_index: Option<i64>,
    pub call_id: Option<String>,
    pub finish_reason: Option<String>,
    pub response_id: Option<String>,
    pub response_created: Option<i64>,
    pub served_model: Option<String>,
    pub prompt_tokens: Option<i64>,
    pub completion_tokens: Option<i64>,
    pub total_tokens: Option<i64>,
    pub reasoning_tokens: Option<i64>,
    pub cached_tokens: Option<i64>,
    pub cache_write_tokens: Option<i64>,
    pub cache_write_5m_tokens: Option<i64>,
    pub cache_write_1h_tokens: Option<i64>,
    pub provider_type: Option<String>,
    pub user_agent: Option<String>,
    pub sdk_fingerprint: Option<String>,
    pub retry_count: Option<i64>,
    pub requested_model: Option<String>,
    pub provider_request_id: Option<String>,
    pub lb_request_id: Option<String>,
    pub provider_receive_time: Option<String>,
    pub provenance: String,
}

#[derive(Debug, Default, Serialize)]
pub struct SectionRow {
    pub section_id: String,
    pub step_id: String,
    pub parent_id: Option<String>,
    pub position: i64,
    pub kind: String,
    pub content_hash: Option<String>,
    pub bytes: Option<i64>,
}

#[derive(Debug, Default)]
pub struct EntryRow {
    pub context_entry_id: String,
    pub step_id: String,
    pub position: i64,
    pub kind: String,
    pub target_id: String,
    pub content_hash: String,
    pub provenance: String,
}

#[derive(Debug)]
pub struct Side {
    pub turns: Vec<TurnRow>,
    pub exchange_id: String,
}

#[derive(Debug)]
pub struct Adopt {
    pub orphans: Vec<String>,
    pub to_session: String,
    pub moves: Vec<(String, i64)>,
    pub shifts: Vec<(String, i64)>,
}

#[derive(Debug, Default)]
pub struct ConversationUpdate {
    pub side: Option<Side>,
    pub adopt: Option<Adopt>,
    pub completed_session: Option<String>,
    pub session: Option<SessionRow>,
    pub terminated_turns: Vec<TurnRow>,
    pub turn: Option<TurnRow>,
    pub history_turn: Option<TurnRow>,
    pub steps: Vec<StepRow>,
    pub sections: Vec<SectionRow>,
    pub entries: Vec<EntryRow>,
}

impl ConversationUpdate {
    pub(super) fn references<'a>(&'a self, refs: &mut BlobReferences<'a>) -> Result<()> {
        for step in &self.steps {
            refs.optional(&step.content_hash, step.bytes)?;
        }
        for section in &self.sections {
            refs.optional(&section.content_hash, section.bytes)?;
        }
        for entry in &self.entries {
            refs.add(&entry.content_hash, None)?;
        }
        Ok(())
    }
}

fn write_session(tx: &rusqlite::Connection, session: &SessionRow) -> Result<()> {
    let group = session.group.as_ref();
    tx.execute(
        "INSERT INTO session(session_id, harness_id, group_session_id, group_device_id,
                group_account_uuid, harness_role, cache_retention, started_ts_us, last_ts_us)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(session_id) DO UPDATE SET
                last_ts_us = excluded.last_ts_us,
                harness_id = COALESCE(excluded.harness_id, session.harness_id),
                group_session_id = COALESCE(session.group_session_id, excluded.group_session_id),
                group_device_id = COALESCE(session.group_device_id, excluded.group_device_id),
                group_account_uuid = COALESCE(session.group_account_uuid, excluded.group_account_uuid),
                harness_role = COALESCE(session.harness_role, excluded.harness_role),
                cache_retention = COALESCE(excluded.cache_retention, session.cache_retention)",
        params![
            session.session_id,
            session.harness_id,
            group.map(|group| group.session_id.as_str()),
            group.and_then(|group| group.device_id.as_deref()),
            group.and_then(|group| group.account_uuid.as_deref()),
            group.map(|group| group.role.as_str()),
            session.cache_retention,
            session.started_ts_us,
            session.last_ts_us
        ],
    )?;
    Ok(())
}

fn write_turn(tx: &rusqlite::Connection, turn: &TurnRow) -> Result<()> {
    tx.execute(
        "INSERT INTO turn(turn_id, session_id, seq, kind, status, end_reason, started_ts_us, ended_ts_us)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
         ON CONFLICT(turn_id) DO UPDATE SET
            session_id = excluded.session_id,
            seq = excluded.seq,
            kind = excluded.kind,
            status = excluded.status,
            end_reason = COALESCE(excluded.end_reason, turn.end_reason),
            ended_ts_us = COALESCE(excluded.ended_ts_us, turn.ended_ts_us)",
        params![
            turn.turn_id,
            turn.session_id,
            turn.seq,
            turn.kind,
            turn.status,
            turn.end_reason,
            turn.started_ts_us,
            turn.ended_ts_us
        ],
    )?;
    Ok(())
}

pub fn write_rows(
    tx: &rusqlite::Transaction<'_>,
    exchange_id: &str,
    update: &ConversationUpdate,
) -> Result<()> {
    if let Some(side) = &update.side {
        // Retrospective branch detection updates the side kinds and, when
        // necessary, resumes the main turn the provisional branch replaced.
        for turn in &side.turns {
            tx.execute(
                "UPDATE turn SET kind=?2, status=?3, end_reason=?4, ended_ts_us=?5 \
                 WHERE turn_id=?1",
                params![
                    turn.turn_id,
                    turn.kind,
                    turn.status,
                    turn.end_reason,
                    turn.ended_ts_us
                ],
            )?;
        }
    }
    if let Some(adopt) = &update.adopt {
        for (turn_id, seq) in &adopt.moves {
            tx.execute(
                "UPDATE turn SET session_id=?2, seq=?3 WHERE turn_id=?1",
                params![turn_id, adopt.to_session, seq],
            )?;
            tx.execute(
                "UPDATE step SET session_id=?2 WHERE turn_id=?1",
                params![turn_id, adopt.to_session],
            )?;
        }
        for (turn_id, seq) in &adopt.shifts {
            tx.execute(
                "UPDATE turn SET seq=?2 WHERE turn_id=?1",
                params![turn_id, seq],
            )?;
        }
        for orphan in &adopt.orphans {
            tx.execute("DELETE FROM session WHERE session_id=?1", params![orphan])?;
        }
    }
    if let Some(session) = &update.session {
        write_session(tx, session)?;
    }
    for turn in &update.terminated_turns {
        write_turn(tx, turn)?;
    }
    if let Some(turn) = &update.history_turn {
        write_turn(tx, turn)?;
    }
    if let Some(turn) = &update.turn {
        write_turn(tx, turn)?;
    }
    for step in &update.steps {
        tx.execute(
            "INSERT INTO step(step_id, turn_id, session_id, seq, kind, direction, parent_id,
                        content_hash, bytes, ts_us, position, provider_id, provider_index, call_id,
                        finish_reason, response_id, response_created, served_model,
                        prompt_tokens, completion_tokens, total_tokens, reasoning_tokens,
                        cached_tokens, cache_write_tokens, cache_write_5m_tokens,
                        cache_write_1h_tokens, provider_type, user_agent, sdk_fingerprint,
                        retry_count, requested_model, provider_request_id, lb_request_id,
                        provider_receive_time, provenance, exchange_id)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16,
                         ?17, ?18, ?19, ?20, ?21, ?22, ?23, ?24, ?25, ?26, ?27, ?28, ?29, ?30,
                         ?31, ?32, ?33, ?34, ?35, ?36)",
            params![
                step.step_id,
                step.turn_id,
                step.session_id,
                step.seq,
                step.kind,
                step.direction,
                step.parent_id,
                step.content_hash,
                step.bytes,
                step.ts_us,
                step.position,
                step.provider_id,
                step.provider_index,
                step.call_id,
                step.finish_reason,
                step.response_id,
                step.response_created,
                step.served_model,
                step.prompt_tokens,
                step.completion_tokens,
                step.total_tokens,
                step.reasoning_tokens,
                step.cached_tokens,
                step.cache_write_tokens,
                step.cache_write_5m_tokens,
                step.cache_write_1h_tokens,
                step.provider_type,
                step.user_agent,
                step.sdk_fingerprint,
                step.retry_count,
                step.requested_model,
                step.provider_request_id,
                step.lb_request_id,
                step.provider_receive_time,
                step.provenance,
                exchange_id
            ],
        )?;
    }
    for section in &update.sections {
        tx.execute(
            "INSERT INTO section(section_id, step_id, parent_id, position, kind, content_hash, bytes)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                section.section_id,
                section.step_id,
                section.parent_id,
                section.position,
                section.kind,
                section.content_hash,
                section.bytes
            ],
        )?;
    }
    for entry in &update.entries {
        let written = tx.execute(
            "INSERT INTO context_entry(context_entry_id, step_id, position, kind, target_id,
                        content_hash, provenance)
                 SELECT ?1, ?2, ?3, kind, step_id, content_hash, 'recalled'
                 FROM step WHERE step_id=?5 AND kind=?4 AND content_hash=?6 AND ?7='recalled'",
            params![
                entry.context_entry_id,
                entry.step_id,
                entry.position,
                entry.kind,
                entry.target_id,
                entry.content_hash,
                entry.provenance
            ],
        )?;
        ensure!(
            written == 1,
            "invalid recalled context target {}",
            entry.target_id
        );
    }
    Ok(())
}
