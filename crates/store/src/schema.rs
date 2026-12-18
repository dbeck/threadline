use std::fs;
use std::io::ErrorKind;
use std::path::Path;

use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags, OptionalExtension, types::Value};
use tempfile::NamedTempFile;

use crate::conversation::checkpoint;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Writer {
    Store,
    Raw,
    Conversation,
}

impl Writer {
    fn version(self) -> &'static str {
        match self {
            Self::Store | Self::Raw => "10",
            Self::Conversation => "11",
        }
    }

    fn marker(self) -> Option<&'static str> {
        match self {
            Self::Store => None,
            Self::Raw => Some("raw-v1"),
            Self::Conversation => Some("conversation-v1"),
        }
    }
}

pub(crate) fn reader(path: &Path) -> Result<Connection> {
    Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .with_context(|| format!("open {}", path.display()))
}

pub(crate) fn open_read_only(path: &Path) -> Result<Connection> {
    let db = reader(path)?;
    match version(&db)?.as_str() {
        "10" => check_index(&db)?,
        "11" => check_format(&db, Writer::Conversation)?,
        other => anyhow::bail!("unsupported Threadline schema {other}"),
    }
    Ok(db)
}

fn version(database: &Connection) -> Result<String> {
    database
        .query_row(
            "SELECT value FROM meta WHERE key = 'schema_version'",
            [],
            |r| r.get(0),
        )
        .context("missing or unreadable Threadline schema version")
}

fn check_index(database: &Connection) -> Result<()> {
    database
        .prepare("SELECT hash, kind, bytes, codec, path FROM blob LIMIT 0")
        .context("invalid Threadline blob index")?;
    Ok(())
}

fn create(db: &mut Connection, writer: Writer) -> Result<()> {
    let tx = db.transaction()?;
    tx.execute_batch(include_str!("schema.sql"))?;
    tx.execute(
        "INSERT INTO meta VALUES ('schema_version', ?1)",
        [writer.version()],
    )?;
    if let Some(marker) = writer.marker() {
        tx.execute_batch(include_str!("event.sql"))?;
        tx.execute("INSERT INTO meta VALUES ('capture_format', ?1)", [marker])?;
    }
    if writer == Writer::Conversation {
        tx.execute_batch(include_str!("conversation.sql"))?;
        tx.execute("INSERT INTO meta VALUES ('parsed_change_head', '0')", [])?;
        tx.execute(
            "INSERT INTO checkpoint VALUES (1, 1, 0, 0, ?1)",
            [checkpoint::initial_state()?],
        )?;
    }
    tx.commit()?;
    Ok(())
}

fn check_writer(db: &Connection, writer: Writer) -> Result<()> {
    let found = version(db)?;
    ensure!(
        found == writer.version(),
        "expected Threadline schema {}, found {found}",
        writer.version()
    );
    if writer == Writer::Store {
        return check_index(db);
    }
    check_format(db, writer)?;
    if writer == Writer::Conversation {
        // Counting catches gaps. The independent head also catches a missing final change.
        let valid: bool = db
            .query_row(
                "SELECT last_change_seq BETWEEN 0 AND head
                 AND (last_change_seq > 0 OR state = ?1)
                 AND head = (SELECT count(*) FROM parsed_change)
                 AND CAST(head AS TEXT) = (SELECT value FROM meta WHERE key='parsed_change_head')
             FROM checkpoint, (SELECT COALESCE(MAX(change_seq), 0) AS head FROM parsed_change)
             WHERE id=1 AND format=1",
                [checkpoint::initial_state()?],
                |r| r.get(0),
            )
            .context("missing or incompatible conversation checkpoint")?;
        ensure!(valid, "invalid checkpoint or incomplete parsed changes");
    }
    Ok(())
}

pub(crate) fn check_raw_reader(db: &Connection) -> Result<()> {
    match version(db)?.as_str() {
        "10" => check_format(db, Writer::Raw),
        "11" => check_format(db, Writer::Conversation),
        other => anyhow::bail!("unsupported Threadline schema {other}"),
    }
}

fn check_format(db: &Connection, writer: Writer) -> Result<()> {
    let marker = writer.marker().context("expected a capture format")?;
    let format: Option<String> = db
        .query_row(
            "SELECT value FROM meta WHERE key='capture_format'",
            [],
            |r| r.get(0),
        )
        .optional()?;
    ensure!(
        format.as_deref() == Some(marker),
        "capture requires a new directory or a {marker} store"
    );
    let triggers: i64 = db.query_row(
        "SELECT count(*) FROM sqlite_schema WHERE type='trigger'",
        [],
        |r| r.get(0),
    )?;
    ensure!(triggers == 0, "unexpected triggers in {marker} store");
    let mut reference = Connection::open_in_memory()?;
    create(&mut reference, writer)?;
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
            "invalid {marker} {name}"
        );
    }
    if writer == Writer::Conversation {
        return Ok(());
    }
    let has_conversation_rows: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM turn)
             OR EXISTS(SELECT 1 FROM step)
             OR EXISTS(SELECT 1 FROM section)
             OR EXISTS(SELECT 1 FROM context_entry)",
        [],
        |row| row.get(0),
    )?;
    ensure!(
        !has_conversation_rows,
        "raw capture store contains conversation rows"
    );
    Ok(())
}

fn rows(db: &Connection, query: &str) -> Result<Vec<Vec<Value>>> {
    let mut stmt = db.prepare(query)?;
    let n = stmt.column_count();
    Ok(stmt
        .query_map([], |r| (0..n).map(|i| r.get(i)).collect())?
        .collect::<rusqlite::Result<_>>()?)
}

pub(crate) fn check_destination(root: &Path, writer: Writer) -> Result<()> {
    if writer != Writer::Store {
        match fs::symlink_metadata(root.join("writer.lock")) {
            Ok(meta) => ensure!(meta.is_file(), "expected a regular writer lock file"),
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(err) => return Err(err.into()),
        }
    }
    let path = root.join("store.db");
    if path.try_exists()? {
        let db = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        check_writer(&db, writer)?;
    } else if writer != Writer::Store {
        for item in fs::read_dir(root)? {
            let item = item?;
            ensure!(
                item.file_name() == "writer.lock" && item.metadata()?.len() <= 11,
                "capture requires an empty directory or a compatible capture store"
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

pub(crate) fn open(root: &Path, writer: Writer) -> Result<Connection> {
    let path = root.join("store.db");
    if !path.try_exists()? {
        let temporary = NamedTempFile::new_in(root)?;
        let mut db = Connection::open(temporary.path())?;
        create(&mut db, writer)?;
        drop(db);
        if writer != Writer::Store {
            temporary.as_file().sync_all()?;
        }
        temporary.persist_noclobber(&path)?;
    }

    let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    check_writer(&db, writer)?;
    let mode: String = db.query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))?;
    db.pragma_update(
        None,
        "synchronous",
        if writer != Writer::Store {
            "FULL"
        } else {
            "NORMAL"
        },
    )?;
    if writer != Writer::Store {
        let sync: i32 = db.pragma_query_value(None, "synchronous", |r| r.get(0))?;
        ensure!(
            mode.eq_ignore_ascii_case("wal") && sync == 2,
            "capture requires WAL and FULL synchronization"
        );
    }
    Ok(db)
}

#[test]
fn checkpoint_failure_rolls_back_schema_creation() -> Result<()> {
    let mut db = Connection::open_in_memory()?;
    // A temporary view shadows the insert target without interfering with the main DDL.
    db.execute_batch("CREATE TEMP VIEW checkpoint AS SELECT 1")?;
    let error = create(&mut db, Writer::Conversation).unwrap_err();
    assert!(error.to_string().contains("cannot modify checkpoint"));
    let count: i64 = db.query_row("SELECT count(*) FROM main.sqlite_schema", [], |r| r.get(0))?;
    assert_eq!(count, 0);
    Ok(())
}
