use std::path::Path;

use rusqlite::{Connection, params};
use tempfile::tempdir;
use threadline_store::Store;

mod common;
use common::{assert_error, cli, stdout};

fn list(root: &Path, args: &[&str]) -> String {
    let args = [&["session", "list"], args].concat();
    String::from_utf8(stdout(cli(root, &args))).unwrap()
}

fn insert(db: &Connection, id: &str, started: i64, last: i64) {
    db.execute(
        "INSERT INTO session (session_id, started_ts_us, last_ts_us) VALUES (?1, ?2, ?3)",
        params![id, started, last],
    )
    .unwrap();
}

#[test]
fn lists_the_latest_start_first_and_breaks_ties_by_id() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let _store = Store::open(root).unwrap();
    assert_eq!(list(root, &[]), "");

    let mut db = Connection::open(root.join("store.db")).unwrap();
    insert(&db, "old", 1, 900);
    insert(&db, "tied-b", 5, 6);
    insert(&db, "tied-a", 5, 7);
    insert(&db, "new", 9, 9);
    db.execute_batch(
        "INSERT INTO turn (turn_id, session_id, seq, kind, status, started_ts_us)
         VALUES ('t1', 'old', 0, 'history', 'completed', 1),
                ('t2', 'old', 1, 'work', 'active', 1),
                ('t3', 'new', 0, 'work', 'active', 9);",
    )
    .unwrap();
    assert_eq!(
        list(root, &[]),
        "new\t9\t9\t1\ntied-a\t5\t7\t0\ntied-b\t5\t6\t0\nold\t1\t900\t2\n"
    );
    assert_eq!(
        list(root, &["--limit", "2"]),
        "new\t9\t9\t1\ntied-a\t5\t7\t0\n"
    );

    let tx = db.transaction().unwrap();
    insert(&tx, "uncommitted", 10, 10);
    assert!(!list(root, &[]).contains("uncommitted"));
}

#[test]
fn limits_the_list_to_twenty_sessions() {
    let dir = tempdir().unwrap();
    let _store = Store::open(dir.path()).unwrap();
    let db = Connection::open(dir.path().join("store.db")).unwrap();
    for n in 1..=21 {
        insert(&db, &format!("s{n}"), n, n);
    }
    let listed = list(dir.path(), &[]);
    assert_eq!(listed.lines().count(), 20);
    assert!(!listed.contains("s1\t"));
}

#[test]
fn a_later_response_does_not_change_the_last_request() {
    let dir = tempdir().unwrap();
    let _store = Store::open(dir.path()).unwrap();
    let db = Connection::open(dir.path().join("store.db")).unwrap();
    insert(&db, "s", 1, 2);
    db.execute_batch(
        "INSERT INTO step (step_id, session_id, kind, direction, provenance, ts_us, exchange_id)
         VALUES ('answer', 's', 'Prose', 'response', 'observed', 50, 'x');",
    )
    .unwrap();
    assert_eq!(list(dir.path(), &[]), "s\t1\t2\t0\n");
}

#[test]
fn reports_usage_errors_missing_stores_and_invalid_rows() {
    let dir = tempdir().unwrap();
    let missing = dir.path().join("missing");
    for value in ["0", "-1", "many"] {
        let output = cli(&missing, &["session", "list", "--limit", value]);
        assert_error(output, 2, "error:");
    }
    assert_error(cli(&missing, &["session", "list"]), 1, "store.db");
    assert!(!missing.exists());

    let _store = Store::open(dir.path()).unwrap();
    let db = Connection::open(dir.path().join("store.db")).unwrap();
    insert(&db, "valid", 2, 2);
    insert(&db, "bad\tid", 1, 1);
    assert_error(cli(dir.path(), &["session", "list"]), 1, "session ID");
}
