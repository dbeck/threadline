use std::path::Path;

use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags};
use tempfile::NamedTempFile;

const VERSION: &str = "10";

pub(crate) fn open_read_only(path: &Path) -> Result<Connection> {
    let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .with_context(|| format!("open {}", path.display()))?;
    check(&db)?;
    Ok(db)
}

fn check(database: &Connection) -> Result<()> {
    let version: String = database
        .query_row(
            "SELECT value FROM meta WHERE key = 'schema_version'",
            [],
            |r| r.get(0),
        )
        .context("missing or unreadable Threadline schema version")?;
    ensure!(
        version == VERSION,
        "expected Threadline schema {VERSION}, found {version}"
    );
    database
        .prepare("SELECT hash, kind, bytes, codec, path FROM blob LIMIT 0")
        .context("invalid Threadline blob index")?;
    Ok(())
}

pub(crate) fn open(root: &Path) -> Result<Connection> {
    let path = root.join("store.db");
    if !path.try_exists()? {
        // Publish only a fully initialized database. An interrupted creation can be retried.
        let temporary = NamedTempFile::new_in(root)?;
        let mut db = Connection::open(temporary.path())?;
        let tx = db.transaction()?;
        tx.execute_batch(include_str!("schema.sql"))?;
        tx.execute(
            "INSERT INTO meta(key, value) VALUES ('schema_version', ?1)",
            [VERSION],
        )?;
        tx.commit()?;
        drop(db);
        temporary.persist_noclobber(&path)?;
    }

    let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    check(&db)?;
    db.pragma_update(None, "journal_mode", "WAL")?;
    db.pragma_update(None, "synchronous", "NORMAL")?;
    Ok(db)
}
