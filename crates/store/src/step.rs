use std::path::Path;

use anyhow::{Context, Result, ensure};
use rusqlite::{OptionalExtension, Transaction};

use crate::{blobs, checked_size, schema};

pub fn list_step_references(root: impl AsRef<Path>) -> Result<Vec<String>> {
    let db = schema::open_read_only(&root.as_ref().join("store.db"))?;
    let mut statement = db.prepare(
        "SELECT kind, step_id, content_hash FROM step
         WHERE content_hash IS NOT NULL
         ORDER BY ts_us DESC NULLS LAST, step_id ASC LIMIT 20",
    )?;
    let mut rows = statement.query([])?;
    let mut references = Vec::new();
    while let Some(row) = rows.next()? {
        let kind: String = row.get(0)?;
        let id: String = row.get(1)?;
        let hash: String = row.get(2)?;
        validate_step_fields(&kind, &id)?;
        references.push(format_reference(&kind, &id, &hash)?);
    }
    Ok(references)
}

pub(super) fn validate_step_fields(kind: &str, id: &str) -> Result<()> {
    for field in [kind, id] {
        ensure!(
            !field.is_empty() && !field.contains(':') && !field.contains(char::is_control),
            "invalid step reference field {field:?}"
        );
    }
    Ok(())
}

pub(super) fn format_reference(kind: &str, id: &str, hash: &str) -> Result<String> {
    blobs::validate_hash(hash).with_context(|| format!("invalid content hash for step {id}"))?;
    Ok(format!("${kind}:{id}:{hash}"))
}

fn parse_reference(reference: &str) -> Result<(&str, &str, &str)> {
    const FORMAT: &str = "expected a step reference of the form $kind:id:hash";
    let (kind, rest) = reference
        .strip_prefix('$')
        .and_then(|text| text.split_once(':'))
        .context(FORMAT)?;
    let (id, hash) = rest.split_once(':').context(FORMAT)?;
    validate_step_fields(kind, id)?;
    Ok((kind, id, hash))
}

pub fn read_step_content(root: impl AsRef<Path>, reference: &str) -> Result<Vec<u8>> {
    let (kind, id, hash) = parse_reference(reference)?;
    let relative = blobs::relative_path(hash)?;

    let root = root.as_ref();
    let db = schema::open_read_only(&root.join("store.db"))?;
    let mut statement = db.prepare(
        "SELECT b.bytes, b.codec, b.path FROM step AS s JOIN blob AS b ON b.hash = s.content_hash
         WHERE s.step_id = ?1 AND s.kind = ?2 AND s.content_hash = ?3",
    ).context("cannot query captured steps")?;
    let mut rows = statement.query([id, kind, hash])?;
    let row = rows
        .next()?
        .with_context(|| format!("no indexed content matches {reference}"))?;
    let size = checked_size(row, &relative).with_context(|| format!("blob {hash}"))?;
    blobs::read(&root.join("blobs").join(relative), hash, size)
}

#[derive(Debug, PartialEq, Eq)]
pub struct TurnSteps {
    pub turn_id: String,
    pub steps: Vec<TurnStep>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct TurnStep {
    pub step_id: String,
    pub seq: Option<i64>,
    pub kind: String,
    pub content_reference: Option<String>,
}

pub fn turn_steps_from_step(root: impl AsRef<Path>, reference: &str) -> Result<TurnSteps> {
    let (kind, id, hash) = parse_reference(reference)?;
    blobs::validate_hash(hash)?;
    let mut db = schema::open_read_only(&root.as_ref().join("store.db"))?;
    let tx = db.transaction()?;
    let turn_id = tx
        .query_row(
            "SELECT turn_id FROM step WHERE step_id = ?1 AND kind = ?2 AND content_hash = ?3",
            [id, kind, hash],
            |row| row.get::<_, Option<String>>(0),
        )
        .optional()?
        .with_context(|| format!("no recorded step matches {reference}"))?
        .with_context(|| format!("step {id} has no recorded turn"))?;

    read_turn_steps(&tx, turn_id)
}

pub(super) fn validate_id(id: &str, label: &str) -> Result<()> {
    ensure!(
        !id.is_empty() && !id.contains(char::is_control),
        "invalid {label} {id:?}"
    );
    Ok(())
}

pub fn turn_steps_by_id(root: impl AsRef<Path>, turn_id: &str) -> Result<TurnSteps> {
    validate_id(turn_id, "turn ID")?;
    let mut db = schema::open_read_only(&root.as_ref().join("store.db"))?;
    let tx = db.transaction()?;
    let turn_id = recorded_turn_id(&tx, turn_id)?;
    read_turn_steps(&tx, turn_id)
}

pub(super) fn recorded_turn_id(tx: &Transaction<'_>, turn_id: &str) -> Result<String> {
    tx.query_row(
        "SELECT turn_id FROM turn WHERE turn_id = ?1",
        [turn_id],
        |row| row.get(0),
    )
    .optional()?
    .with_context(|| format!("no recorded turn matches {turn_id}"))
}

fn read_turn_steps(tx: &Transaction<'_>, turn_id: String) -> Result<TurnSteps> {
    let mut statement = tx.prepare(
        "SELECT seq, kind, step_id, content_hash FROM step WHERE turn_id = ?1
         ORDER BY seq ASC NULLS LAST, step_id ASC",
    )?;
    let mut rows = statement.query([&turn_id])?;
    let mut steps = Vec::new();
    while let Some(row) = rows.next()? {
        let kind: String = row.get(1)?;
        let step_id: String = row.get(2)?;
        let hash: Option<String> = row.get(3)?;
        validate_step_fields(&kind, &step_id)?;
        let content_reference = hash
            .as_deref()
            .map(|hash| format_reference(&kind, &step_id, hash))
            .transpose()?;
        steps.push(TurnStep {
            step_id,
            seq: row.get(0)?,
            kind,
            content_reference,
        });
    }
    Ok(TurnSteps { turn_id, steps })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_existence_read_sets_the_snapshot_for_turn_members() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let writer = crate::Store::open(root)?;
        let mut reader = schema::open_read_only(&root.join("store.db"))?;
        let tx = reader.transaction()?;

        writer.db.execute(
            "INSERT INTO turn (turn_id, session_id, seq, kind, status, started_ts_us)
             VALUES ('t', 's', 0, 'work', 'active', 1)",
            [],
        )?;
        let id = recorded_turn_id(&tx, "t")?;
        writer.db.execute(
            "INSERT INTO step (step_id, turn_id, session_id, seq, kind, direction, provenance)
             VALUES ('context', 't', 's', 0, 'UserContext', 'request', 'observed')",
            [],
        )?;
        assert!(read_turn_steps(&tx, id)?.steps.is_empty());
        tx.commit()?;

        let turn = turn_steps_by_id(root, "t")?;
        assert_eq!(turn.steps.len(), 1);
        assert_eq!(turn.steps[0].step_id, "context");
        Ok(())
    }
}
