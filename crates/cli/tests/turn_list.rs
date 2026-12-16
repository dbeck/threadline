use std::path::Path;
use std::process::{Command, Output};

use rusqlite::{Connection, params};
use tempfile::tempdir;
use threadline_store::Store;

fn cli(root: &Path, args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_threadline"));
    command.arg("--store").arg(root).args(args);
    command
}

fn list(root: &Path, args: &[&str]) -> Output {
    cli(root, &["turn", "list"]).args(args).output().unwrap()
}

fn stdout(output: Output) -> String {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stderr.is_empty());
    String::from_utf8(output.stdout).unwrap()
}

fn assert_error(output: Output, code: i32, message: &str) {
    assert_eq!(output.status.code(), Some(code));
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains(message), "{stderr}");
}

fn insert(
    db: &Connection,
    id: &str,
    session: &str,
    seq: i64,
    kind: &str,
    status: &str,
    started: i64,
) {
    db.execute(
        "INSERT INTO turn (turn_id, session_id, seq, kind, status, started_ts_us)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![id, session, seq, kind, status, started],
    )
    .unwrap();
}

#[test]
fn filters_before_limiting_across_sessions() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let _store = Store::open(root).unwrap();
    let db = Connection::open(root.join("store.db")).unwrap();
    insert(&db, "old", "main", 7, "work", "completed", 1);
    let older = "old\tmain\t7\twork\tcompleted\n";

    let mut newest = String::new();
    let mut work = String::new();
    let mut completed = String::new();
    for n in (1..=10).rev() {
        let session = format!("session-{n}");
        let active = format!("active-{n}");
        let side = format!("side-{n}");
        insert(&db, &active, &session, 0, "work", "active", 2 * n);
        insert(&db, &side, &session, 1, "side", "completed", 2 * n + 1);
        let active_row = format!("{active}\t{session}\t0\twork\tactive\n");
        let side_row = format!("{side}\t{session}\t1\tside\tcompleted\n");
        newest.push_str(&side_row);
        newest.push_str(&active_row);
        work.push_str(&active_row);
        completed.push_str(&side_row);
    }
    assert_eq!(stdout(list(root, &[])), newest);
    assert_eq!(stdout(list(root, &["--kind", "work"])), work + older);
    assert_eq!(
        stdout(list(root, &["--status", "completed"])),
        completed + older
    );
    for args in [
        &["--kind", "work", "--status", "completed"][..],
        &["--kind", "work", "--status", "completed", "--limit", "1"],
    ] {
        assert_eq!(stdout(list(root, args)), older);
    }
    assert_eq!(
        stdout(list(root, &["--limit", "9223372036854775807"])),
        newest + older
    );
    assert_eq!(stdout(list(root, &["--kind", "Work"])), "");
    assert_eq!(stdout(list(root, &["--status", "unknown"])), "");
}

#[test]
fn equal_start_times_break_ties_by_full_turn_id() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let _store = Store::open(root).unwrap();
    let db = Connection::open(root.join("store.db")).unwrap();
    insert(&db, "turn-b", "s1", 0, "history", "active", 100);
    insert(&db, "turn-a", "s2", 3, "work", "terminated", 100);
    let first = "turn-a\ts2\t3\twork\tterminated\n";
    assert_eq!(stdout(list(root, &["--limit", "1"])), first);
    assert_eq!(
        stdout(list(root, &[])),
        format!("{first}turn-b\ts1\t0\thistory\tactive\n")
    );
}

#[test]
fn concurrent_readers_see_only_committed_turns() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let _store = Store::open(root).unwrap();
    let mut db = Connection::open(root.join("store.db")).unwrap();
    let tx = db.transaction().unwrap();
    insert(&tx, "turn", "session", 1, "work", "active", 100);
    assert_eq!(stdout(list(root, &[])), "");
    tx.commit().unwrap();
    assert_eq!(stdout(list(root, &[])), "turn\tsession\t1\twork\tactive\n");
}

#[test]
fn validates_usage_before_opening_the_store() {
    let dir = tempdir().unwrap();
    let root = dir.path().join("missing");
    for value in ["0", "-1", "9223372036854775808", "many"] {
        assert_error(list(&root, &["--limit", value]), 2, "error:");
    }
    for name in ["--kind", "--status", "--limit"] {
        assert_error(list(&root, &[name]), 2, name);
    }
    assert_error(list(&root, &[]), 1, "store.db");
    assert!(!root.exists());
    assert_error(list(dir.path(), &[]), 1, "store.db");
    assert!(dir.path().read_dir().unwrap().next().is_none());
}

#[test]
fn a_bad_row_leaves_stdout_empty() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let _store = Store::open(root).unwrap();
    let db = Connection::open(root.join("store.db")).unwrap();
    insert(&db, "valid", "s", 1, "work", "active", 100);
    for (id, session, kind, status, field) in [
        ("", "s", "work", "active", "turn_id"),
        ("bad", "s\tother", "work", "active", "session_id"),
        ("bad", "s", "", "active", "kind"),
        ("bad", "s", "work", "active\n", "status"),
    ] {
        insert(&db, id, session, 0, kind, status, 10);
        assert_error(list(root, &[]), 1, field);
        db.execute("DELETE FROM turn WHERE turn_id = ?1", [id])
            .unwrap();
    }
    insert(&db, "bad", "s", 0, "work", "active", 10);
    db.execute("UPDATE turn SET seq = 'invalid' WHERE turn_id = 'bad'", [])
        .unwrap();
    assert_error(list(root, &[]), 1, "seq");
    db.execute(
        "UPDATE meta SET value = 'unsupported' WHERE key = 'schema_version'",
        [],
    )
    .unwrap();
    assert_error(list(root, &[]), 1, "schema");
}

#[test]
fn lists_turns_when_only_the_session_index_is_missing() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let _store = Store::open(root).unwrap();
    let db = Connection::open(root.join("store.db")).unwrap();
    db.execute("DROP INDEX turn_by_session", []).unwrap();
    insert(&db, "turn", "session", 0, "work", "active", 1);
    assert_eq!(stdout(list(root, &[])), "turn\tsession\t0\twork\tactive\n");
    let count: i64 = db
        .query_row(
            "SELECT count(*) FROM pragma_index_list('turn') WHERE name = 'turn_by_session'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 0);
}

#[test]
fn step_only_and_blob_only_stores_report_the_missing_turn_table() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let store = Store::open(root).unwrap();
    let db = Connection::open(root.join("store.db")).unwrap();
    db.execute("DROP TABLE turn", []).unwrap();
    let hash = store.put("section", b"answer").unwrap();
    db.execute("INSERT INTO step (step_id, session_id, turn_id, seq, kind, direction, provenance, content_hash)
                VALUES ('step', 's', 't', 1, 'Prose', 'response', 'observed', ?1)", [&hash]).unwrap();
    let reference = format!("$Prose:step:{hash}");
    assert_error(list(root, &[]), 1, "no such table: turn");
    let lookup = cli(root, &["turn", "steps", "--from-step", &reference])
        .output()
        .unwrap();
    assert_eq!(stdout(lookup), format!("1\tProse\t{reference}\n"));
    db.execute("DROP TABLE step", []).unwrap();
    assert_error(list(root, &[]), 1, "no such table: turn");
    let count: i64 = db
        .query_row(
            "SELECT count(*) FROM sqlite_schema WHERE name = 'turn'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 0);
}
