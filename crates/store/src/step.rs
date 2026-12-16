use std::path::Path;

use anyhow::{Context, Result, ensure};

use crate::{blobs, checked_size, schema};

pub fn read_step_content(root: impl AsRef<Path>, reference: &str) -> Result<Vec<u8>> {
    const FORMAT: &str = "expected a step reference of the form $kind:id:hash";
    let (kind, rest) = reference
        .strip_prefix('$')
        .and_then(|text| text.split_once(':'))
        .context(FORMAT)?;
    let (id, hash) = rest.split_once(':').context(FORMAT)?;
    ensure!(!kind.is_empty() && !id.is_empty(), "{FORMAT}");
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
