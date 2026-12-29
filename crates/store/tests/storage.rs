use std::fs;
use std::path::Path;
use std::process::Command;

use rusqlite::Connection;
use tempfile::tempdir;
use threadline_store::{Store, verify};

const HASH: &str = "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824";

fn index(root: &Path) -> Connection {
    Connection::open(root.join("store.db")).unwrap()
}

fn count_files(dir: &Path) -> usize {
    fs::read_dir(dir)
        .unwrap()
        .map(|entry| {
            let path = entry.unwrap().path();
            if path.is_dir() { count_files(&path) } else { 1 }
        })
        .sum()
}

#[test]
fn duplicate_bytes_keep_one_file_and_the_first_kind() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let store = Store::open(root).unwrap();
    assert_eq!(store.put("text", b"hello").unwrap(), HASH);
    assert_eq!(store.put("tool_output", b"hello").unwrap(), HASH);
    drop(store);

    let db = index(root);
    let row: (String, String, i64, String, String) = db
        .query_row("SELECT hash, kind, bytes, codec, path FROM blob", [], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
        })
        .unwrap();
    assert_eq!(
        row,
        (
            HASH.into(),
            "text".into(),
            5,
            "none".into(),
            format!("2c/f2/{HASH}")
        )
    );
    assert_eq!(
        db.query_row("SELECT COUNT(*) FROM blob", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        1
    );
    assert_eq!(count_files(&root.join("blobs")), 1);
    assert_eq!(count_files(&root.join("tmp")), 0);
    assert_eq!(
        fs::read(root.join("blobs/2c/f2").join(HASH)).unwrap(),
        b"hello"
    );
    assert_eq!(Store::open(root).unwrap().get(HASH).unwrap(), b"hello");
}

#[test]
fn empty_and_binary_content_round_trip() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let empty = store.put("empty", &[]).unwrap();
    let binary = store.put("body", &[0xff, 0, 0x80]).unwrap();
    assert_ne!(empty, binary);
    assert_eq!(store.get(&empty).unwrap(), b"");
    assert_eq!(store.get(&binary).unwrap(), [0xff, 0, 0x80]);
}

#[test]
fn only_registered_lowercase_digests_can_be_read() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    for invalid in [
        "",
        "abc",
        &HASH.to_uppercase(),
        &"é".repeat(32),
        &"/".repeat(64),
    ] {
        assert!(
            store
                .get(invalid)
                .unwrap_err()
                .to_string()
                .contains("lowercase SHA-256")
        );
    }
    store.put("text", b"hello").unwrap();
    index(dir.path()).execute("DELETE FROM blob", []).unwrap();
    assert!(
        store
            .get(HASH)
            .unwrap_err()
            .to_string()
            .contains("unregistered")
    );
}

#[test]
fn damaged_or_missing_files_fail_reads_and_duplicate_puts() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    store.put("text", b"hello").unwrap();
    let file = dir.path().join("blobs/2c/f2").join(HASH);
    fs::write(&file, b"HELLO").unwrap();
    assert!(
        store
            .get(HASH)
            .unwrap_err()
            .to_string()
            .contains("hash mismatch")
    );
    assert!(store.put("text", b"hello").is_err());
    fs::remove_file(&file).unwrap();
    assert!(store.get(HASH).is_err());
    assert!(store.put("text", b"hello").is_err());
}

#[test]
fn inconsistent_index_entries_fail_reads_and_duplicate_puts() {
    for change in [
        "bytes = 4",
        "bytes = -1",
        "codec = 'other'",
        "path = 'unrelated'",
    ] {
        let dir = tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        store.put("text", b"hello").unwrap();
        index(dir.path())
            .execute(&format!("UPDATE blob SET {change}"), [])
            .unwrap();
        assert!(store.get(HASH).is_err(), "{change}");
        assert!(store.put("text", b"hello").is_err(), "{change}");
        let report = verify(dir.path()).unwrap();
        assert_eq!(report.checked, 1);
        assert_eq!(report.problems.len(), 1, "{change}");
        assert!(report.problems[0].contains(HASH), "{change}");
    }
}

#[test]
fn a_failed_registration_can_be_retried_after_reopening() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let db = index(dir.path());
    db.execute_batch("CREATE TRIGGER stop_insert BEFORE INSERT ON blob BEGIN SELECT RAISE(ABORT, 'interrupted'); END;").unwrap();
    assert!(store.put("text", b"hello").is_err());
    assert!(store.get(HASH).is_err());
    assert_eq!(
        fs::read(dir.path().join("blobs/2c/f2").join(HASH)).unwrap(),
        b"hello"
    );
    drop(store);
    db.execute_batch("DROP TRIGGER stop_insert").unwrap();
    drop(db);
    let reopened = Store::open(dir.path()).unwrap();
    assert_eq!(reopened.put("text", b"hello").unwrap(), HASH);
    assert_eq!(reopened.get(HASH).unwrap(), b"hello");
}

#[test]
fn unsupported_databases_are_left_intact() {
    for ddl in [
        "CREATE TABLE unrelated(x INTEGER)",
        "CREATE TABLE meta(key TEXT, value TEXT); INSERT INTO meta VALUES ('schema_version', '9')",
    ] {
        let dir = tempdir().unwrap();
        index(dir.path()).execute_batch(ddl).unwrap();
        let path = dir.path().join("store.db");
        let before = fs::read(&path).unwrap();
        assert!(verify(dir.path()).is_err());
        assert!(Store::open(dir.path()).is_err());
        assert_eq!(fs::read(&path).unwrap(), before);
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
        let lock = dir.path().join("writer.lock");
        fs::write(&lock, "previous writer").unwrap();
        assert!(Store::open(dir.path()).is_err());
        assert_eq!(fs::read(&path).unwrap(), before);
        assert_eq!(fs::read_to_string(lock).unwrap(), "previous writer");
    }
}

#[test]
fn unrelated_files_prevent_initialization() {
    let dir = tempdir().unwrap();
    let file = dir.path().join("user-file");
    fs::write(&file, b"content").unwrap();
    assert!(Store::open(dir.path()).is_err());
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    fs::remove_file(&file).unwrap();

    let lock = dir.path().join("writer.lock");
    fs::write(&lock, b"unrelated").unwrap();
    assert!(Store::open(dir.path()).is_err());
    assert_eq!(fs::read(&lock).unwrap(), b"unrelated");
    fs::write(&lock, b"").unwrap();
    assert!(Store::open(dir.path()).is_ok());
}

#[test]
fn verification_continues_after_malformed_rows_in_digest_order() {
    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    store.put("text", b"hello").unwrap();
    let db = index(dir.path());
    db.execute("UPDATE blob SET bytes = 'unknown'", []).unwrap();
    db.execute(
        "INSERT INTO blob(hash, kind, bytes, path) VALUES ('../x', 'text', 5, 'outside')",
        [],
    )
    .unwrap();

    let report = verify(dir.path()).unwrap();
    assert_eq!(report.checked, 2);
    assert_eq!(report.problems.len(), 2);
    assert!(report.problems[0].contains("../x"));
    assert!(report.problems[1].contains(HASH));
    let stored_size: String = db
        .query_row("SELECT bytes FROM blob WHERE hash = ?1", [HASH], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(stored_size, "unknown");
    assert_eq!(
        fs::read(dir.path().join("blobs/2c/f2").join(HASH)).unwrap(),
        b"hello"
    );
}

#[test]
fn a_second_process_cannot_open_the_store_for_writing() {
    const CHILD_ROOT: &str = "THREADLINE_TEST_LOCKED_STORE";
    if let Some(root) = std::env::var_os(CHILD_ROOT) {
        let error = Store::open(root).err().expect("writer lock must be held");
        assert!(error.to_string().contains("another writer holds"));
        return;
    }

    let dir = tempdir().unwrap();
    let store = Store::open(dir.path()).unwrap();
    let status = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "a_second_process_cannot_open_the_store_for_writing",
        ])
        .env(CHILD_ROOT, dir.path())
        .status()
        .unwrap();
    assert!(status.success());
    drop(store);
    assert!(Store::open(dir.path()).is_ok());
}

fn assert_table_columns(db: &Connection, table: &str, expected: &[(&str, &str, bool, bool)]) {
    let mut columns = db
        .prepare("SELECT name, type, [notnull], pk FROM pragma_table_info(?1) ORDER BY cid")
        .unwrap();
    let mut rows = columns.query([table]).unwrap();
    for &(name, sql_type, required, primary) in expected {
        let row = rows.next().unwrap().expect(name);
        assert_eq!(row.get::<_, String>(0).unwrap(), name);
        assert_eq!(row.get::<_, String>(1).unwrap(), sql_type, "{name}");
        assert_eq!(row.get::<_, bool>(2).unwrap(), required, "{name}");
        assert_eq!(row.get::<_, bool>(3).unwrap(), primary, "{name}");
    }
    assert!(rows.next().unwrap().is_none());
}

fn assert_lookup_index(db: &Connection, table: &str, name: &str, expected: &[&str]) {
    let (unique, partial): (bool, bool) = db
        .query_row(
            "SELECT [unique], partial FROM pragma_index_list(?1) WHERE name = ?2",
            [table, name],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert!(!unique && !partial);
    let mut statement = db
        .prepare("SELECT name FROM pragma_index_info(?1) ORDER BY seqno")
        .unwrap();
    let columns = statement
        .query_map([name], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(columns, expected);
}

#[test]
fn a_new_store_indexes_steps_by_turn_and_sequence() {
    let dir = tempdir().unwrap();
    let _store = Store::open(dir.path()).unwrap();
    let db = index(dir.path());
    assert_lookup_index(&db, "step", "step_by_turn", &["turn_id", "seq"]);
}

#[test]
fn a_new_store_has_the_turn_table_and_session_index() {
    let dir = tempdir().unwrap();
    let _store = Store::open(dir.path()).unwrap();
    let db = index(dir.path());
    assert_table_columns(
        &db,
        "turn",
        &[
            ("turn_id", "TEXT", false, true),
            ("session_id", "TEXT", true, false),
            ("seq", "INTEGER", true, false),
            ("kind", "TEXT", true, false),
            ("status", "TEXT", true, false),
            ("end_reason", "TEXT", false, false),
            ("started_ts_us", "INTEGER", true, false),
            ("ended_ts_us", "INTEGER", false, false),
        ],
    );
    assert_lookup_index(&db, "turn", "turn_by_session", &["session_id", "seq"]);
}

#[test]
fn a_new_store_indexes_context_entries_by_owner_and_position() {
    let dir = tempdir().unwrap();
    let _store = Store::open(dir.path()).unwrap();
    let db = index(dir.path());
    assert_table_columns(
        &db,
        "context_entry",
        &[
            ("context_entry_id", "TEXT", false, true),
            ("step_id", "TEXT", true, false),
            ("position", "INTEGER", true, false),
            ("kind", "TEXT", true, false),
            ("target_id", "TEXT", true, false),
            ("content_hash", "TEXT", true, false),
            ("provenance", "TEXT", true, false),
        ],
    );
    assert_lookup_index(
        &db,
        "context_entry",
        "context_by_step",
        &["step_id", "position"],
    );
}

#[test]
fn a_new_store_indexes_sections_by_owner_and_position() {
    let dir = tempdir().unwrap();
    let _store = Store::open(dir.path()).unwrap();
    let db = index(dir.path());
    assert_table_columns(
        &db,
        "section",
        &[
            ("section_id", "TEXT", false, true),
            ("step_id", "TEXT", true, false),
            ("parent_id", "TEXT", false, false),
            ("position", "INTEGER", true, false),
            ("kind", "TEXT", true, false),
            ("content_hash", "TEXT", false, false),
            ("bytes", "INTEGER", false, false),
        ],
    );
    assert_lookup_index(&db, "section", "section_by_step", &["step_id", "position"]);
}
