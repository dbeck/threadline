use std::path::Path;

use anyhow::{Context, Result, ensure};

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
        let (kind, id, hash) = self.parse_reference(reference)?;
        let relative = blobs::relative_path(hash)?;
        let db = schema::open_read_only(&root.join("store.db"))?;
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
        let row = rows
            .next()?
            .with_context(|| format!("no indexed content matches {reference}"))?;
        let size = checked_size(row, &relative).with_context(|| format!("blob {hash}"))?;
        if let Self::Section = self
            && let Some(section_bytes) = row.get::<_, Option<i64>>("section_bytes")?
        {
            ensure!(section_bytes == size, "size mismatch for section {id}");
        }
        blobs::read(&root.join("blobs").join(relative), hash, size)
    }
}
