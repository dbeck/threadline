use std::path::Path;
use std::process::{Command, Output};

use rusqlite::{Connection, params};
use tempfile::tempdir;
use threadline_store::{Store, turn_context_by_id};

fn cli(root: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_threadline"))
        .arg("--store")
        .arg(root)
        .args(args)
        .output()
        .unwrap()
}

fn context(root: &Path, id: &str) -> Output {
    cli(root, &["turn", "context", "--turn-id", id])
}

fn stdout(output: Output) -> Vec<u8> {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stderr.is_empty());
    output.stdout
}

fn assert_error(output: Output, code: i32, message: &str) {
    assert_eq!(output.status.code(), Some(code));
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains(message), "{stderr}");
}

fn insert_turns(db: &Connection) {
    db.execute_batch(
        "INSERT INTO turn(turn_id, session_id, seq, kind, status, started_ts_us) VALUES
         ('past', 's', 0, 'history', 'active', 1), ('current', 's', 1, 'work', 'completed', 2)",
    )
    .unwrap();
}

fn step(db: &Connection, id: &str, turn: &str, kind: &str, hash: Option<&str>) {
    let direction = if kind == "ToolCall" {
        "response"
    } else {
        "request"
    };
    db.execute(
        "INSERT INTO step(step_id, turn_id, session_id, kind, direction, provenance, content_hash)
         VALUES (?1, ?2, 's', ?3, ?4, 'observed', ?5)",
        params![id, turn, kind, direction, hash],
    )
    .unwrap();
}

fn entry(db: &Connection, id: &str, position: i64, kind: &str, target: &str, hash: &str) {
    db.execute(
        "INSERT INTO context_entry(context_entry_id, step_id, position, kind, target_id, content_hash, provenance)
         VALUES (?1, 'context', ?2, ?3, ?4, ?5, 'recalled')",
        params![id, position, kind, target, hash],
    ).unwrap();
}

#[test]
fn follows_a_listed_turn_to_recalled_evidence() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let store = Store::open(root).unwrap();
    let db = Connection::open(root.join("store.db")).unwrap();
    insert_turns(&db);
    step(&db, "context", "current", "UserContext", None);
    let question = store.put("section", b"which file?").unwrap();
    let call = store.put("section", b"read").unwrap();
    let result = store.put("section", b"OK\n").unwrap();
    for (id, pos, kind, target, hash) in [
        ("e-result", 3, "ToolResult", "result", &result),
        ("e-call", 2, "ToolCall", "call", &call),
        ("e-question", 1, "UserMessage", "question", &question),
    ] {
        step(&db, target, "past", kind, Some(hash));
        entry(&db, id, pos, kind, target, hash);
    }
    db.execute(
        "INSERT INTO turn(turn_id, session_id, seq, kind, status, started_ts_us)
         VALUES ('other', 's', 2, 'work', 'active', 3)",
        [],
    )
    .unwrap();
    step(&db, "other-context", "other", "UserContext", None);
    db.execute(
        "INSERT INTO context_entry(context_entry_id, step_id, position, kind, target_id, content_hash, provenance)
         VALUES ('other-entry', 'other-context', 1, 'UserMessage', 'question', ?1, 'recalled')",
        [&question],
    ).unwrap();
    let listed = String::from_utf8(stdout(cli(
        root,
        &["turn", "list", "--kind", "work", "--status", "completed"],
    )))
    .unwrap();
    assert_eq!(listed, "current\ts\t1\twork\tcompleted\n");
    let (id, _) = listed.split_once('\t').unwrap();
    let output = String::from_utf8(stdout(context(root, id))).unwrap();
    assert_eq!(
        output,
        format!(
            "1\tUserMessage\t$UserMessage:question:{question}\trecalled\n\
         2\tToolCall\t$ToolCall:call:{call}\trecalled\n\
         3\tToolResult\t$ToolResult:result:{result}\trecalled\n"
        )
    );
    let reference = output.lines().last().unwrap().split('\t').nth(2).unwrap();
    assert_eq!(stdout(cli(root, &["step", "content", reference])), b"OK\n");

    let opening = turn_context_by_id(root, id).unwrap();
    assert_eq!(opening.turn_id, id);
    assert_eq!(opening.context_step_id, "context");
    let pairs: Vec<_> = opening
        .entries
        .iter()
        .map(|e| (e.context_entry_id.as_str(), e.target_step_id.as_str()))
        .collect();
    assert_eq!(
        pairs,
        [
            ("e-question", "question"),
            ("e-call", "call"),
            ("e-result", "result")
        ]
    );
}

#[test]
fn returns_every_entry_with_its_own_id_even_when_positions_and_bytes_match() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let _store = Store::open(root).unwrap();
    let db = Connection::open(root.join("store.db")).unwrap();
    insert_turns(&db);
    step(&db, "context", "current", "UserContext", None);
    let hash = "a".repeat(64);
    let mut expected = String::new();
    for n in (0..52).rev() {
        let target = format!("target-{:02}", 51 - n);
        step(&db, &target, "past", "UserMessage", Some(&hash));
        entry(
            &db,
            &format!("entry-{n:02}"),
            1,
            "UserMessage",
            &target,
            &hash,
        );
    }
    let opening = turn_context_by_id(root, "current").unwrap();
    assert_eq!(opening.entries.len(), 52);
    for (n, row) in opening.entries.iter().enumerate() {
        let target = format!("target-{:02}", 51 - n);
        assert_eq!(row.context_entry_id, format!("entry-{n:02}"));
        assert_eq!(row.target_step_id, target);
        expected.push_str(&format!(
            "1\tUserMessage\t$UserMessage:{target}:{hash}\trecalled\n"
        ));
    }
    assert_eq!(stdout(context(root, "current")), expected.as_bytes());
}

#[test]
fn distinguishes_unknown_missing_empty_and_ambiguous_context() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let _store = Store::open(root).unwrap();
    let db = Connection::open(root.join("store.db")).unwrap();
    insert_turns(&db);
    assert_error(context(root, "cur"), 1, "no recorded turn matches cur");
    assert_error(
        context(root, "current"),
        1,
        "turn current has no opening context",
    );
    step(&db, "question", "current", "UserMessage", None);
    assert_error(
        context(root, "current"),
        1,
        "turn current has no opening context",
    );
    step(&db, "context", "current", "UserContext", None);
    assert!(stdout(context(root, "current")).is_empty());
    let opening = turn_context_by_id(root, "current").unwrap();
    assert_eq!(opening.turn_id, "current");
    assert_eq!(opening.context_step_id, "context");
    assert!(opening.entries.is_empty());
    step(&db, "duplicate", "current", "UserContext", None);
    assert!(turn_context_by_id(root, "current").is_err());
    assert_error(
        context(root, "current"),
        1,
        "multiple opening context steps",
    );
}

#[test]
fn rejects_a_late_invalid_entry_without_partial_output() {
    for (change, error) in [
        (
            "UPDATE context_entry SET provenance='observed' WHERE position=2",
            "invalid provenance",
        ),
        (
            "UPDATE context_entry SET provenance='derived' WHERE position=2",
            "invalid provenance",
        ),
        (
            "UPDATE context_entry SET provenance='unknown' WHERE position=2",
            "invalid provenance",
        ),
        (
            "UPDATE context_entry SET kind='bad:kind' WHERE position=2",
            "invalid step reference field",
        ),
        (
            "UPDATE context_entry SET target_id='bad:id' WHERE position=2",
            "invalid step reference field",
        ),
        (
            "UPDATE context_entry SET context_entry_id='' WHERE position=2",
            "invalid context entry ID",
        ),
        ("DELETE FROM step WHERE step_id='b'", "missing step b"),
        (
            "UPDATE step SET kind='ToolResult' WHERE step_id='b'",
            "disagrees with target step",
        ),
        (
            "UPDATE step SET content_hash=NULL WHERE step_id='b'",
            "disagrees with target step",
        ),
        (
            "UPDATE step SET content_hash=lower(hex(zeroblob(32))) WHERE step_id='b'",
            "disagrees with target step",
        ),
        (
            "UPDATE step SET content_hash='invalid' WHERE step_id='b';
          UPDATE context_entry SET content_hash='invalid' WHERE position=2",
            "invalid content hash",
        ),
    ] {
        let dir = tempdir().unwrap();
        let root = dir.path();
        let _store = Store::open(root).unwrap();
        let db = Connection::open(root.join("store.db")).unwrap();
        insert_turns(&db);
        step(&db, "context", "current", "UserContext", None);
        let hash = "a".repeat(64);
        for (id, pos) in [("a", 1), ("b", 2)] {
            step(&db, id, "past", "UserMessage", Some(&hash));
            entry(&db, &format!("e-{id}"), pos, "UserMessage", id, &hash);
        }
        db.execute_batch(change).unwrap();
        assert_error(context(root, "current"), 1, error);
    }
}

#[test]
fn reads_only_committed_entries_while_the_writer_is_open() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let _store = Store::open(root).unwrap();
    let mut db = Connection::open(root.join("store.db")).unwrap();
    insert_turns(&db);
    step(&db, "context", "current", "UserContext", None);
    let hash = "a".repeat(64);
    let tx = db.transaction().unwrap();
    step(&tx, "result", "past", "ToolResult", Some(&hash));
    entry(&tx, "e", 1, "ToolResult", "result", &hash);
    assert!(stdout(context(root, "current")).is_empty());
    tx.commit().unwrap();
    assert_eq!(
        stdout(context(root, "current")),
        format!("1\tToolResult\t$ToolResult:result:{hash}\trecalled\n").as_bytes()
    );
}

#[test]
fn older_stores_stay_readable_without_schema_repairs() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let _store = Store::open(root).unwrap();
    let db = Connection::open(root.join("store.db")).unwrap();
    insert_turns(&db);
    step(&db, "context", "current", "UserContext", None);
    let hash = "a".repeat(64);
    step(&db, "q", "past", "UserMessage", Some(&hash));
    entry(&db, "e", 1, "UserMessage", "q", &hash);
    let expected = stdout(context(root, "current"));
    db.execute("DROP INDEX context_by_step", []).unwrap();
    assert_eq!(stdout(context(root, "current")), expected);
    let count = |name: &str| {
        db.query_row(
            "SELECT count(*) FROM sqlite_schema WHERE name=?1",
            [name],
            |r| r.get::<_, i64>(0),
        )
        .unwrap()
    };
    assert_eq!(count("context_by_step"), 0);
    db.execute("DROP TABLE context_entry", []).unwrap();
    assert_error(context(root, "current"), 1, "no such table: context_entry");
    assert_eq!(count("context_entry"), 0);
    assert_eq!(
        stdout(cli(root, &["turn", "steps", "--turn-id", "current"])),
        b"-\tUserContext\t-\n"
    );
    db.execute_batch("DROP TABLE step; DROP TABLE turn")
        .unwrap();
    assert_error(context(root, "current"), 1, "no such table: turn");
    assert!(stdout(cli(root, &["store", "verify"])).starts_with(b"Verified indexed blobs:"));
}

#[test]
fn validates_arguments_before_opening_a_missing_store() {
    let dir = tempdir().unwrap();
    let root = dir.path().join("missing");
    for args in [&["turn", "context"][..], &["turn", "context", "--turn-id"]] {
        assert_error(cli(&root, args), 2, "--turn-id");
    }
    for id in ["", "bad\tid"] {
        assert_error(context(&root, id), 1, "invalid turn ID");
    }
    assert_error(context(&root, "current"), 1, "store.db");
    assert!(!root.exists());
}
