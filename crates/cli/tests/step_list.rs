use std::path::Path;
use std::process::{Command, Output};

use rusqlite::{Connection, params};
use tempfile::tempdir;
use threadline_store::Store;

fn step(root: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_threadline"))
        .arg("--store")
        .arg(root)
        .arg("step")
        .args(args)
        .output()
        .unwrap()
}

fn list(root: &Path) -> String {
    let output = step(root, &["list"]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stderr.is_empty());
    String::from_utf8(output.stdout).unwrap()
}

fn insert(db: &Connection, id: &str, kind: &str, hash: Option<&str>, time: Option<i64>) {
    db.execute(
        "INSERT INTO step (step_id, session_id, kind, direction, provenance, content_hash, ts_us, exchange_id)
         VALUES (?1, 'test-session', ?2, 'response', 'observed', ?3, ?4, 'exchange')",
        params![id, kind, hash, time],
    )
    .unwrap();
}

#[test]
fn listed_references_read_the_content_of_each_occurrence() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let store = Store::open(root).unwrap();
    assert_eq!(list(root), "");

    let bytes = b"hello\0\xff";
    let hash = store.put("section", bytes).unwrap();
    let db = Connection::open(root.join("store.db")).unwrap();
    let first = "00000000-044c-7de3-a903-022c8be51523";
    let second = "00000000-0834-753d-abdb-053e65475885";
    insert(&db, first, "Prose", Some(&hash), None);
    insert(&db, second, "Thinking", Some(&hash), Some(100));
    insert(&db, "context", "UserContext", None, Some(200));

    let output = list(root);
    assert_eq!(
        output,
        format!("$Thinking:{second}:{hash}\n$Prose:{first}:{hash}\n")
    );
    for reference in output.lines() {
        let content = step(root, &["content", reference]);
        assert!(content.status.success());
        assert_eq!(content.stdout, bytes);
        assert!(content.stderr.is_empty());
    }
}

#[test]
fn newest_twenty_break_timestamp_ties_by_id() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let store = Store::open(root).unwrap();
    let hash = store.put("section", b"text").unwrap();
    let db = Connection::open(root.join("store.db")).unwrap();
    for n in (1..=21).rev() {
        insert(&db, &format!("tied-{n:02}"), "Prose", Some(&hash), Some(10));
    }
    insert(&db, "newest", "Prose", Some(&hash), Some(11));
    insert(&db, "no-content", "UserContext", None, Some(12));

    let mut expected = format!("$Prose:newest:{hash}\n");
    for n in 1..=19 {
        expected.push_str(&format!("$Prose:tied-{n:02}:{hash}\n"));
    }
    assert_eq!(list(root), expected);
}

#[test]
fn reports_a_missing_store_and_malformed_stored_references() {
    let dir = tempdir().unwrap();
    let root = dir.path().join("capture");
    let missing = step(&root, &["list"]);
    assert_eq!(missing.status.code(), Some(1));
    assert!(missing.stdout.is_empty());
    assert!(
        String::from_utf8(missing.stderr)
            .unwrap()
            .contains("store.db")
    );
    assert!(!root.exists());

    let store = Store::open(&root).unwrap();
    let hash = store.put("section", b"text").unwrap();
    let db = Connection::open(root.join("store.db")).unwrap();
    insert(&db, "valid", "Prose", Some(&hash), Some(2));
    for (kind, digest) in [("Prose\nextra", hash.as_str()), ("Prose", "invalid")] {
        insert(&db, "bad", kind, Some(digest), Some(1));
        let output = step(&root, &["list"]);
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
        assert!(!output.stderr.is_empty());
        db.execute("DELETE FROM step WHERE step_id = 'bad'", [])
            .unwrap();
    }
}
