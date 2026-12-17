use std::fs;
use std::io::ErrorKind;
use std::path::Path;

use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags, OptionalExtension, types::Value};
use tempfile::NamedTempFile;

const VERSION: &str = "10";
const CAPTURE_FORMAT: &str = "raw-v1";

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

fn create(db: &mut Connection, capture: bool) -> Result<()> {
    let tx = db.transaction()?;
    tx.execute_batch(include_str!("schema.sql"))?;
    tx.execute("INSERT INTO meta VALUES ('schema_version', ?1)", [VERSION])?;
    if capture {
        tx.execute_batch(include_str!("event.sql"))?;
        tx.execute(
            "INSERT INTO meta VALUES ('capture_format', ?1)",
            [CAPTURE_FORMAT],
        )?;
    }
    tx.commit()?;
    Ok(())
}

pub(crate) fn check_capture(db: &Connection) -> Result<()> {
    let format: Option<String> = db
        .query_row(
            "SELECT value FROM meta WHERE key='capture_format'",
            [],
            |r| r.get(0),
        )
        .optional()?;
    ensure!(
        format.as_deref() == Some(CAPTURE_FORMAT),
        "capture requires a new directory or a {CAPTURE_FORMAT} store"
    );
    let triggers: i64 = db.query_row(
        "SELECT count(*) FROM sqlite_schema WHERE type='trigger'",
        [],
        |r| r.get(0),
    )?;
    ensure!(triggers == 0, "unexpected triggers in raw capture store");
    let mut reference = Connection::open_in_memory()?;
    create(&mut reference, true)?;
    // Compare structural metadata so equivalent SQL formatting is accepted.
    let tables = "SELECT name,type,ncol,wr,strict FROM pragma_table_list
        WHERE schema='main' AND name NOT GLOB 'sqlite_*' ORDER BY name";
    let columns = "SELECT t.name,c.name,c.type,c.[notnull],c.dflt_value,c.pk,c.hidden
        FROM pragma_table_list t, pragma_table_xinfo(t.name) c
        WHERE t.schema='main' AND t.name NOT GLOB 'sqlite_*' ORDER BY t.name,c.cid";
    let indexes = "SELECT t.name,i.name,i.[unique],i.origin,i.partial,c.name,c.[desc],c.coll,c.key
        FROM pragma_table_list t, pragma_index_list(t.name) i, pragma_index_xinfo(i.name) c
        WHERE t.schema='main' ORDER BY t.name,i.name,c.seqno";
    for (name, query) in [
        ("tables", tables),
        ("columns", columns),
        ("indexes", indexes),
    ] {
        ensure!(
            rows(db, query)? == rows(&reference, query)?,
            "invalid raw capture {name}"
        );
    }
    let has_derived_rows: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM turn)
             OR EXISTS(SELECT 1 FROM step)
             OR EXISTS(SELECT 1 FROM section)
             OR EXISTS(SELECT 1 FROM context_entry)",
        [],
        |row| row.get(0),
    )?;
    ensure!(!has_derived_rows, "raw capture store contains derived rows");
    Ok(())
}

fn rows(db: &Connection, query: &str) -> Result<Vec<Vec<Value>>> {
    let mut stmt = db.prepare(query)?;
    let n = stmt.column_count();
    Ok(stmt
        .query_map([], |r| (0..n).map(|i| r.get(i)).collect())?
        .collect::<rusqlite::Result<_>>()?)
}

pub(crate) fn check_destination(root: &Path, capture: bool) -> Result<()> {
    if capture {
        match fs::symlink_metadata(root.join("writer.lock")) {
            Ok(meta) => ensure!(meta.is_file(), "expected a regular writer lock file"),
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(err) => return Err(err.into()),
        }
    }
    let path = root.join("store.db");
    if path.try_exists()? {
        let db = open_read_only(&path)?;
        if capture {
            check_capture(&db)?;
        }
    } else if capture {
        for item in fs::read_dir(root)? {
            let item = item?;
            ensure!(
                item.file_name() == "writer.lock" && item.metadata()?.len() <= 11,
                "capture requires an empty directory or a marked raw store"
            );
            let contents = fs::read_to_string(item.path())?;
            ensure!(
                contents.is_empty() || contents.trim_end().parse::<u32>().is_ok(),
                "capture destination contains an unrelated lock file"
            );
        }
    }
    Ok(())
}

pub(crate) fn open(root: &Path, capture: bool) -> Result<Connection> {
    let path = root.join("store.db");
    if !path.try_exists()? {
        let temporary = NamedTempFile::new_in(root)?;
        let mut db = Connection::open(temporary.path())?;
        create(&mut db, capture)?;
        drop(db);
        if capture {
            temporary.as_file().sync_all()?;
        }
        temporary.persist_noclobber(&path)?;
    }

    let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    check(&db)?;
    if capture {
        check_capture(&db)?;
    }
    let mode: String = db.query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))?;
    db.pragma_update(None, "synchronous", if capture { "FULL" } else { "NORMAL" })?;
    if capture {
        let sync: i32 = db.pragma_query_value(None, "synchronous", |r| r.get(0))?;
        ensure!(
            mode.eq_ignore_ascii_case("wal") && sync == 2,
            "capture requires WAL and FULL synchronization"
        );
    }
    Ok(db)
}
