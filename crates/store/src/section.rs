use std::path::Path;

use anyhow::Result;
use rusqlite::Transaction;

use crate::context::opening_context_id;
use crate::conversation::SectionRow;
use crate::reference::ReferenceTarget::Section;
use crate::schema;
use crate::step::{recorded_turn_id, validate_id};

#[derive(Debug, PartialEq, Eq)]
pub struct TurnSections {
    pub turn_id: String,
    pub context_step_id: String,
    pub sections: Vec<TurnSection>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct TurnSection {
    pub section_id: String,
    pub position: i64,
    pub kind: String,
    pub content_reference: Option<String>,
}

pub fn read_section_content(root: impl AsRef<Path>, reference: &str) -> Result<Vec<u8>> {
    Section.read_content(root.as_ref(), reference)
}

pub fn turn_sections_by_id(root: impl AsRef<Path>, turn_id: &str) -> Result<TurnSections> {
    validate_id(turn_id, "turn ID")?;
    let mut db = schema::open_read_only(&root.as_ref().join("store.db"))?;
    let tx = db.transaction()?;
    let turn_id = recorded_turn_id(&tx, turn_id)?;
    let context_step_id = opening_context_id(&tx, &turn_id)?;
    let sections = step_sections(&tx, &context_step_id)?
        .into_iter()
        .map(|section| {
            let content_reference = section
                .content_hash
                .as_deref()
                .map(|hash| Section.format_reference(&section.kind, &section.section_id, hash))
                .transpose()?;
            Ok(TurnSection {
                section_id: section.section_id,
                position: section.position,
                kind: section.kind,
                content_reference,
            })
        })
        .collect::<Result<_>>()?;
    Ok(TurnSections {
        turn_id,
        context_step_id,
        sections,
    })
}

pub(super) fn step_sections(tx: &Transaction<'_>, owner: &str) -> Result<Vec<SectionRow>> {
    read_sections(tx, "step_id = ?1 ORDER BY position, section_id", owner)
}

pub(super) fn read_sections(
    tx: &Transaction<'_>,
    selection: &str,
    id: &str,
) -> Result<Vec<SectionRow>> {
    let mut statement = tx.prepare(&format!(
        "SELECT section_id, step_id, parent_id, position, kind, content_hash, bytes FROM section
         WHERE {selection}"
    ))?;
    let mut rows = statement.query([id])?;
    let mut sections = Vec::new();
    while let Some(row) = rows.next()? {
        let section_id: String = row.get("section_id")?;
        let kind: String = row.get("kind")?;
        Section.validate_fields(&kind, &section_id)?;
        sections.push(SectionRow {
            section_id,
            step_id: row.get("step_id")?,
            parent_id: row.get("parent_id")?,
            position: row.get("position")?,
            kind,
            content_hash: row.get("content_hash")?,
            bytes: row.get("bytes")?,
        });
    }
    Ok(sections)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn opening_sections_share_the_turn_lookup_snapshot() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let store = crate::Store::open(dir.path())?;
        store.db.execute_batch(
            "INSERT INTO turn(turn_id,session_id,seq,kind,status,started_ts_us)
             VALUES ('t','s',0,'work','active',1);
             INSERT INTO step(step_id,turn_id,session_id,kind,direction,provenance,exchange_id)
             VALUES ('owner','t','s','UserContext','request','observed','exchange');",
        )?;
        let mut reader = schema::open_read_only(&dir.path().join("store.db"))?;
        let tx = reader.transaction()?;
        let id = recorded_turn_id(&tx, "t")?;
        store.db.execute(
            "INSERT INTO section(section_id, step_id, position, kind)
             VALUES ('new', 'owner', 0, 'SystemPrompt')",
            [],
        )?;
        let owner = opening_context_id(&tx, &id)?;
        assert!(step_sections(&tx, &owner)?.is_empty());
        assert_eq!(
            turn_sections_by_id(dir.path(), &id)?.sections[0].section_id,
            "new"
        );
        Ok(())
    }
}
