//! Store bytes in a Threadline capture and retrieve them by SHA-256.

mod blobs;
pub mod browser;
pub mod canonical;
mod context;
pub mod conversation;
pub mod ids;
mod lock;
pub mod raw;
mod reference;
mod schema;
mod search;
mod section;
mod session;
mod stats;
mod step;
mod turn;
mod usage;
mod verify;

pub use context::{ContextEntry, TurnContext, turn_context_by_id};
pub use conversation::{CaptureIssue, ConversationStore, IssueKind};
pub use raw::append::{EventBlob, EventRecord};
pub use raw::{
    ContentWriter, RawContentHeaders, RawDirection, RawEvent, RawExchangeSummary, RawHeaderValue,
    RawOutcome, list_raw_exchanges, raw_exchange_events, write_raw_exchange_content,
    write_raw_exchange_content_with,
};
pub use reference::read_content;
pub use schema::VERSION as SCHEMA_VERSION;
pub use search::{StepMatch, search_steps};
pub use section::{TurnSection, TurnSections, read_section_content, turn_sections_by_id};
pub use session::{SessionSummary, list_sessions};
pub use stats::{ConversationCounts, SessionStats, StoreStats, session_stats, store_stats};
pub use step::{
    TurnStep, TurnSteps, list_step_references, read_step_content, turn_steps_by_id,
    turn_steps_from_step,
};
pub use turn::details::{
    SectionContent, StepContent, StepGroup, StepSource, TurnDetails, turn_details,
};
pub use turn::{TurnSummary, list_turns};
pub use usage::{ModelResponseCount, UsageTotals, day_usage};
pub use verify::{VerificationReport, verify};

use std::fs::{self, File};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, Row, params};

pub struct Store {
    root: PathBuf,
    db: Connection,
    // Tests replace this to simulate a disk that cannot make a file durable.
    sync_blob: fn(&Path, &Path) -> Result<()>,
    _lock: lock::WriterLock,
}

impl Store {
    pub fn open(root: impl AsRef<Path>) -> Result<Self> {
        let root = root.as_ref();
        fs::create_dir_all(root)?;
        let root = root.canonicalize()?;
        let lock_path = root.join("writer.lock");
        // Reject unrelated databases before creating or updating a writer lock.
        // schema::open rechecks the version under the lock.
        schema::check_destination(&root)?;
        let lock = lock::acquire(&lock_path)?;
        if !root.join("store.db").try_exists()? {
            schema::check_destination(&root)?;
        }
        let db = schema::open(&root)?;
        fs::create_dir_all(root.join("blobs"))?;
        fs::create_dir_all(root.join("tmp"))?;
        for directory in root.ancestors() {
            File::open(directory)?.sync_all()?;
        }
        Ok(Self {
            root,
            db,
            sync_blob: blobs::sync,
            _lock: lock,
        })
    }

    /// Store exact bytes and return their lowercase SHA-256 digest.
    /// Repeated content keeps the kind supplied on its first successful insertion.
    pub fn put(&self, kind: &str, bytes: &[u8]) -> Result<String> {
        let blob = self.prepare_blob(blobs::hash(bytes), bytes)?;
        if !blob.indexed {
            blob.register(&self.db, kind)?;
        }
        Ok(blob.hash)
    }

    /// Publish and sync new content so that the caller can register it.
    fn prepare_blob(&self, hash: String, bytes: &[u8]) -> Result<PreparedBlob> {
        let relative = blobs::relative_path(&hash)?;
        let path = self.root.join("blobs").join(&relative);
        let size = i64::try_from(bytes.len())?;
        let indexed_size = indexed_size(&self.db, &hash, &relative)?;
        if let Some(indexed) = indexed_size {
            ensure!(indexed == size, "size mismatch in blob index for {hash}");
            blobs::read(&path, &hash, size)?;
        } else if path.try_exists()? {
            // A retry may find a published file whose index insertion failed.
            blobs::read(&path, &hash, size)?;
        } else {
            blobs::publish(&path, &self.root.join("tmp"), bytes)?;
        }
        if indexed_size.is_none() {
            (self.sync_blob)(&path, &self.root)?;
        }
        Ok(PreparedBlob {
            hash,
            relative,
            size,
            indexed: indexed_size.is_some(),
        })
    }

    pub fn get(&self, hash: &str) -> Result<Vec<u8>> {
        read_blob(&self.db, &self.root, hash)
    }
}

fn read_blob(db: &Connection, root: &Path, hash: &str) -> Result<Vec<u8>> {
    let relative = blobs::relative_path(hash)?;
    let size =
        indexed_size(db, hash, &relative)?.with_context(|| format!("unregistered blob {hash}"))?;
    blobs::read(&root.join("blobs").join(relative), hash, size)
}

fn indexed_size(db: &Connection, hash: &str, relative: &str) -> Result<Option<i64>> {
    let mut statement = db.prepare_cached("SELECT bytes, codec, path FROM blob WHERE hash = ?1")?;
    let mut rows = statement.query([hash])?;
    rows.next()?
        .map(|row| checked_size(row, relative).with_context(|| format!("blob {hash}")))
        .transpose()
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

struct PreparedBlob {
    hash: String,
    relative: String,
    size: i64,
    indexed: bool,
}

impl PreparedBlob {
    fn register(&self, db: &Connection, kind: &str) -> Result<()> {
        db.execute(
            "INSERT INTO blob(hash, kind, bytes, codec, path) VALUES (?1, ?2, ?3, 'none', ?4)",
            params![self.hash, kind, self.size, self.relative],
        )
        .context("register blob")?;
        Ok(())
    }
}
