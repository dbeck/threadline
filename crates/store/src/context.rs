use std::path::Path;

use anyhow::{Context, Result, ensure};
use rusqlite::{Transaction, params};

use crate::reference::ReferenceTarget::Step;
use crate::schema;
use crate::step::{recorded_turn_id, validate_id};

#[derive(Debug)]
pub struct TurnContext {
    pub turn_id: String,
    pub context_step_id: String,
    pub entries: Vec<ContextEntry>,
}

#[derive(Debug)]
pub struct ContextEntry {
    pub context_entry_id: String,
    pub position: i64,
    pub kind: String,
    pub target_step_id: String,
    pub content_hash: String,
    pub content_reference: String,
    pub provenance: String,
}

pub fn turn_context_by_id(root: impl AsRef<Path>, turn_id: &str) -> Result<TurnContext> {
    validate_id(turn_id, "turn ID")?;
    let mut db = schema::open_read_only(&root.as_ref().join("store.db"))?;
    let tx = db.transaction()?;
    let turn_id = recorded_turn_id(&tx, turn_id)?;
    let context_step_id = opening_context_id(&tx, &turn_id)?;
    let entries = context_entries(&tx, &context_step_id, None, None)?;
    Ok(TurnContext {
        turn_id,
        context_step_id,
        entries,
    })
}

pub(super) fn opening_context_id(tx: &Transaction<'_>, turn_id: &str) -> Result<String> {
    find_opening_context(tx, turn_id)?
        .with_context(|| format!("turn {turn_id} has no opening context"))
}

pub(super) fn find_opening_context(tx: &Transaction<'_>, turn_id: &str) -> Result<Option<String>> {
    let mut statement =
        tx.prepare("SELECT step_id FROM step WHERE turn_id = ?1 AND kind = 'UserContext' LIMIT 2")?;
    let mut rows = statement.query([turn_id])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let id: String = row.get(0)?;
    ensure!(
        rows.next()?.is_none(),
        "turn {turn_id} has multiple opening context steps"
    );
    Step.validate_fields("UserContext", &id)?;
    Ok(Some(id))
}

/// Read the entries in order, starting after a position and up to a limit.
pub(super) fn context_entries(
    tx: &Transaction<'_>,
    context_step_id: &str,
    after: Option<i64>,
    limit: Option<i64>,
) -> Result<Vec<ContextEntry>> {
    let mut statement = tx.prepare(
        "SELECT e.context_entry_id, e.position, e.kind, e.target_id, e.content_hash,
                e.provenance, t.kind AS target_kind, t.content_hash AS target_hash
         FROM context_entry AS e LEFT JOIN step AS t ON t.step_id = e.target_id
         WHERE e.step_id = ?1 AND (?2 IS NULL OR e.position > ?2)
         ORDER BY e.position, e.context_entry_id
         LIMIT coalesce(?3, -1)",
    )?;
    let mut rows = statement.query(params![context_step_id, after, limit])?;
    let mut entries = Vec::new();
    while let Some(row) = rows.next()? {
        let context_entry_id: String = row.get("context_entry_id")?;
        validate_id(&context_entry_id, "context entry ID")?;
        let kind: String = row.get("kind")?;
        let target_step_id: String = row.get("target_id")?;
        let hash: String = row.get("content_hash")?;
        let provenance: String = row.get("provenance")?;
        ensure!(
            provenance == "recalled",
            "invalid provenance {provenance:?} for context entry {context_entry_id}"
        );
        Step.validate_fields(&kind, &target_step_id)?;
        let target_kind = row
            .get::<_, Option<String>>("target_kind")?
            .with_context(|| {
                format!("context entry {context_entry_id} refers to missing step {target_step_id}")
            })?;
        let target_hash: Option<String> = row.get("target_hash")?;
        ensure!(
            kind == target_kind && target_hash.as_ref() == Some(&hash),
            "context entry {context_entry_id} disagrees with target step {target_step_id}"
        );
        let content_reference = Step.format_reference(&kind, &target_step_id, &hash)?;
        entries.push(ContextEntry {
            context_entry_id,
            position: row.get("position")?,
            kind,
            target_step_id,
            content_hash: hash,
            content_reference,
            provenance,
        });
    }
    Ok(entries)
}
