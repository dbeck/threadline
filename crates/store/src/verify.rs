use std::path::Path;

use anyhow::{Context, Result};
use rusqlite::{Connection, OpenFlags, Row};

use crate::{blobs, checked_size, schema};

#[derive(Debug)]
pub struct VerificationReport {
    pub checked: usize,
    pub problems: Vec<String>,
}

/// Check every indexed blob in an existing store. File and metadata problems
/// accumulate in the report. A database error that interrupts the scan returns an error.
pub fn verify(root: impl AsRef<Path>) -> Result<VerificationReport> {
    let root = root.as_ref();
    let database = root.join("store.db");
    let db = Connection::open_with_flags(&database, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .with_context(|| format!("open {}", database.display()))?;
    schema::check(&db)?;
    let directory = root.join("blobs");
    let mut statement = db.prepare("SELECT hash, bytes, codec, path FROM blob ORDER BY hash")?;
    let mut rows = statement.query([])?;
    let mut report = VerificationReport {
        checked: 0,
        problems: Vec::new(),
    };
    while let Some(row) = rows.next()? {
        report.checked += 1;
        if let Err(error) = verify_blob(&directory, row) {
            report.problems.push(format!("{error:#}"));
        }
    }
    Ok(report)
}

fn verify_blob(directory: &Path, row: &Row<'_>) -> Result<()> {
    let hash: String = row.get("hash").context("invalid hash in blob index")?;
    let relative =
        blobs::relative_path(&hash).with_context(|| format!("invalid blob hash {hash:?}"))?;
    let size = checked_size(row, &relative).with_context(|| format!("blob {hash}"))?;
    blobs::read(&directory.join(relative), &hash, size)?;
    Ok(())
}
