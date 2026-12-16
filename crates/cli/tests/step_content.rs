use std::fs;
use std::path::Path;
use std::process::{Command, Output};

use rusqlite::Connection;
use tempfile::tempdir;
use threadline_store::{Store, read_step_content};

const FIRST: &str = "00000000-044c-7de3-a903-022c8be51523";
const SECOND: &str = "00000000-0834-753d-abdb-053e65475885";
const HELLO: &str = "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824";

fn command(root: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_threadline"));
    cmd.arg("--store").arg(root).args(["step", "content"]);
    cmd
}

fn insert_step(db: &Connection, id: &str, kind: &str, direction: &str, hash: &str) {
    db.execute(
        "INSERT INTO step (step_id, session_id, kind, direction, provenance, content_hash)
         VALUES (?1, 'test-session', ?2, ?3, 'observed', ?4)",
        [id, kind, direction, hash],
    )
    .unwrap();
}

fn assert_error(output: Output, code: i32, message: &str) {
    assert_eq!(output.status.code(), Some(code));
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains(message), "{stderr}");
}

#[test]
fn reads_each_occurrence_while_a_writer_is_open() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let store = Store::open(root).unwrap();
    let db = Connection::open(root.join("store.db")).unwrap();
    assert_eq!(store.put("section", b"hello").unwrap(), HELLO);
    for id in [FIRST, SECOND] {
        insert_step(&db, id, "Prose", "response", HELLO);
    }
    for id in [FIRST, SECOND] {
        let reference = format!("$Prose:{id}:{HELLO}");
        assert_eq!(read_step_content(root, &reference).unwrap(), b"hello");
        let output = command(root).arg(reference).output().unwrap();
        assert!(output.status.success());
        assert_eq!(output.stdout, b"hello");
        assert!(output.stderr.is_empty());
    }
}

#[test]
fn writes_binary_content_exactly_and_rejects_mismatched_references() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let store = Store::open(root).unwrap();
    let db = Connection::open(root.join("store.db")).unwrap();
    let bytes = [0, 0xff, 10, 0x80];
    let hash = store.put("payload", &bytes).unwrap();
    insert_step(&db, FIRST, "ToolResult", "request", &hash);
    store.put("section", b"hello").unwrap();
    let output = command(root)
        .arg(format!("$ToolResult:{FIRST}:{hash}"))
        .output()
        .unwrap();
    assert!(output.status.success());
    assert_eq!(output.stdout, bytes);
    assert!(output.stderr.is_empty());

    for reference in [
        format!("$Prose:{FIRST}:{hash}"),
        format!("$ToolResult:{SECOND}:{hash}"),
        format!("$ToolResult:{FIRST}:{HELLO}"),
    ] {
        assert_error(
            command(root).arg(reference).output().unwrap(),
            1,
            "no indexed content",
        );
    }
    for reference in [
        format!("Prose:{FIRST}:{hash}"),
        format!("$:{FIRST}:{hash}"),
        format!("$Prose::{hash}"),
        format!("$Prose:{FIRST}"),
        format!("$Prose:{FIRST}:"),
        format!("$Prose:{FIRST}:{hash}:extra"),
        format!("$Prose:{FIRST}:é"),
    ] {
        let output = command(root).arg(reference).output().unwrap();
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
        assert!(!output.stderr.is_empty());
    }
    assert_error(command(root).output().unwrap(), 2, "Usage:");
}

#[test]
fn withholds_content_if_the_file_or_index_is_damaged() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let store = Store::open(root).unwrap();
    store.put("section", b"hello").unwrap();
    let db = Connection::open(root.join("store.db")).unwrap();
    insert_step(&db, FIRST, "Prose", "response", HELLO);
    let reference = format!("$Prose:{FIRST}:{HELLO}");
    let read = || command(root).arg(&reference).output().unwrap();
    let file = root.join("blobs/2c/f2").join(HELLO);

    db.execute("UPDATE blob SET codec = 'unknown'", []).unwrap();
    assert_error(read(), 1, "unsupported blob codec");
    db.execute("UPDATE blob SET codec = 'none'", []).unwrap();
    fs::write(&file, b"HELLO").unwrap();
    assert_error(read(), 1, "hash mismatch");
    fs::remove_file(&file).unwrap();
    assert_error(read(), 1, "read blob");
    fs::write(&file, b"hello").unwrap();
    db.execute("DELETE FROM blob", []).unwrap();
    assert_error(read(), 1, "no indexed content");
}

#[test]
fn reading_a_missing_store_does_not_create_it() {
    let dir = tempdir().unwrap();
    let root = dir.path().join("missing");
    let reference = format!("$Prose:{FIRST}:{HELLO}");
    assert_error(
        command(&root).arg(&reference).output().unwrap(),
        1,
        "store.db",
    );
    assert!(!root.exists());
}

#[test]
fn a_blob_only_store_remains_readable_without_a_step_table() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let reference = format!("$Prose:{FIRST}:{HELLO}");
    let store = Store::open(root).unwrap();
    store.put("section", b"hello").unwrap();
    drop(store);
    let path = root.join("store.db");
    let db = Connection::open(&path).unwrap();
    db.execute("DROP TABLE step", []).unwrap();
    drop(db);
    let before = fs::read(&path).unwrap();
    assert!(threadline_store::verify(root).unwrap().problems.is_empty());
    assert_error(
        command(root).arg(reference).output().unwrap(),
        1,
        "no such table: step",
    );
    assert_eq!(fs::read(&path).unwrap(), before);
}
