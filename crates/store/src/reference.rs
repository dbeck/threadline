use std::path::Path;

use anyhow::{Context, Result, bail, ensure};
use rusqlite::Connection;

use crate::{blobs, checked_size, schema};

/// What a content reference points to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReferenceTarget {
    Step,
    Section,
}

impl ReferenceTarget {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Step => "step",
            Self::Section => "section",
        }
    }

    pub(super) fn validate_fields(self, kind: &str, id: &str) -> Result<()> {
        for field in [kind, id] {
            ensure!(
                !field.is_empty() && !field.contains(':') && !field.contains(char::is_control),
                "invalid {} reference field {field:?}",
                self.name()
            );
        }
        Ok(())
    }

    pub(super) fn format_reference(self, kind: &str, id: &str, hash: &str) -> Result<String> {
        blobs::validate_hash(hash)
            .with_context(|| format!("invalid content hash for {} {id}", self.name()))?;
        Ok(format!("${kind}:{id}:{hash}"))
    }

    pub(super) fn parse_reference(self, reference: &str) -> Result<(&str, &str, &str)> {
        let expected = || {
            format!(
                "expected a {} reference of the form $kind:id:hash",
                self.name()
            )
        };
        let (kind, rest) = reference
            .strip_prefix('$')
            .and_then(|text| text.split_once(':'))
            .with_context(expected)?;
        let (id, hash) = rest.split_once(':').with_context(expected)?;
        self.validate_fields(kind, id)?;
        blobs::validate_hash(hash)?;
        Ok((kind, id, hash))
    }

    pub(super) fn read_content(self, root: &Path, reference: &str) -> Result<Vec<u8>> {
        let fields = self.parse_reference(reference)?;
        let db = schema::open_read_only(&root.join("store.db"))?;
        self.find_content(&db, root, fields)?
            .with_context(|| format!("no indexed content matches {reference}"))
    }

    fn find_content(
        self,
        db: &Connection,
        root: &Path,
        (kind, id, hash): (&str, &str, &str),
    ) -> Result<Option<Vec<u8>>> {
        let relative = blobs::relative_path(hash)?;
        let sql = match self {
            Self::Step => {
                "SELECT b.bytes, b.codec, b.path
                 FROM step AS s JOIN blob AS b ON b.hash = s.content_hash
                 WHERE s.step_id = ?1 AND s.kind = ?2 AND s.content_hash = ?3"
            }
            Self::Section => {
                "SELECT b.bytes, b.codec, b.path, s.bytes AS section_bytes
                 FROM section AS s JOIN blob AS b ON b.hash = s.content_hash
                 WHERE s.section_id = ?1 AND s.kind = ?2 AND s.content_hash = ?3"
            }
        };
        let mut statement = db
            .prepare(sql)
            .with_context(|| format!("cannot query captured {}s", self.name()))?;
        let mut rows = statement.query([id, kind, hash])?;
        let Some(row) = rows.next()? else {
            return Ok(None);
        };
        let size = checked_size(row, &relative).with_context(|| format!("blob {hash}"))?;
        if let Self::Section = self
            && let Some(section_bytes) = row.get::<_, Option<i64>>("section_bytes")?
        {
            ensure!(section_bytes == size, "size mismatch for section {id}");
        }
        blobs::read(&root.join("blobs").join(relative), hash, size).map(Some)
    }
}

/// Read verified content by the reference of a step or a section.
pub fn read_content(root: impl AsRef<Path>, reference: &str) -> Result<Vec<u8>> {
    use ReferenceTarget::{Section, Step};
    let root = root.as_ref();
    let fields = Step
        .parse_reference(reference)
        .ok()
        .context("expected a step or section reference of the form $kind:id:hash")?;
    let db = schema::open_read_only(&root.join("store.db"))?;
    for target in [Step, Section] {
        if let Some(content) = target.find_content(&db, root, fields)? {
            return Ok(content);
        }
    }
    bail!("no indexed content matches {reference}")
}
