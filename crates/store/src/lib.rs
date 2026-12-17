//! Store bytes in a Threadline capture and retrieve them by SHA-256.

mod blobs;
mod context;
mod lock;
mod reference;
mod schema;
mod section;
mod step;
mod turn;
mod verify;

pub use context::{ContextEntry, TurnContext, turn_context_by_id};
pub use section::{TurnSection, TurnSections, read_section_content, turn_sections_by_id};
pub use step::{
    TurnStep, TurnSteps, list_step_references, read_step_content, turn_steps_by_id,
    turn_steps_from_step,
};
pub use turn::{TurnSummary, list_turns};
pub use verify::{VerificationReport, verify};

use std::fs::{self, File};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, Row, params};

pub struct Store {
    root: PathBuf,
    db: Connection,
    _lock: File,
}

impl Store {
    pub fn open(root: impl AsRef<Path>) -> Result<Self> {
        let root = root.as_ref();
        fs::create_dir_all(root)?;
        let root = root.canonicalize()?;
        let path = root.join("store.db");
        let lock_path = root.join("writer.lock");
        // Reject unrelated databases before creating or updating a writer lock.
        // schema::open rechecks the version under the lock.
        if path.try_exists()? {
            schema::open_read_only(&path)?;
        }
        let lock = lock::acquire(&lock_path)?;
        let db = schema::open(&root)?;
        fs::create_dir_all(root.join("blobs"))?;
        fs::create_dir_all(root.join("tmp"))?;
        Ok(Self {
            root,
            db,
            _lock: lock,
        })
    }

    /// Store exact bytes and return their lowercase SHA-256 digest.
    /// Repeated content keeps the kind supplied on its first successful insertion.
    pub fn put(&self, kind: &str, bytes: &[u8]) -> Result<String> {
        let hash = blobs::hash(bytes);
        let relative = blobs::relative_path(&hash)?;
        let path = self.root.join("blobs").join(&relative);
        let size = i64::try_from(bytes.len())?;
        if let Some(indexed_size) = self.indexed_size(&hash, &relative)? {
            ensure!(
                indexed_size == size,
                "size mismatch in blob index for {hash}"
            );
            blobs::read(&path, &hash, size)?;
            return Ok(hash);
        }

        // A failed insert can leave a complete file. Verify it before adopting it on retry.
        if path.try_exists()? {
            blobs::read(&path, &hash, size)?;
        } else {
            blobs::publish(&path, &self.root.join("tmp"), bytes)?;
        }
        self.db
            .execute(
                "INSERT INTO blob(hash, kind, bytes, codec, path) VALUES (?1, ?2, ?3, 'none', ?4)",
                params![hash, kind, size, relative],
            )
            .context("register blob")?;
        Ok(hash)
    }

    pub fn get(&self, hash: &str) -> Result<Vec<u8>> {
        let relative = blobs::relative_path(hash)?;
        let size = self
            .indexed_size(hash, &relative)?
            .with_context(|| format!("unregistered blob {hash}"))?;
        blobs::read(&self.root.join("blobs").join(relative), hash, size)
    }

    fn indexed_size(&self, hash: &str, relative: &str) -> Result<Option<i64>> {
        let mut statement = self
            .db
            .prepare("SELECT bytes, codec, path FROM blob WHERE hash = ?1")?;
        let mut rows = statement.query([hash])?;
        rows.next()?
            .map(|row| checked_size(row, relative))
            .transpose()
    }
}

fn checked_size(row: &Row<'_>, relative: &str) -> Result<i64> {
    let size: i64 = row.get("bytes")?;
    let codec: String = row.get("codec")?;
    let path: String = row.get("path")?;
    ensure!(path == relative, "path mismatch in blob index");
    ensure!(codec == "none", "unsupported blob codec {codec:?}");
    ensure!(size >= 0, "negative size in blob index");
    Ok(size)
}
