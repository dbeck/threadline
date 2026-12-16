use std::path::Path;
use std::process::{Command, Output};

use rusqlite::{Connection, params};
use tempfile::tempdir;
use threadline_store::{Store, turn_steps_from_step};

fn cli(root: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_threadline"))
        .arg("--store")
        .arg(root)
        .args(args)
        .output()
        .unwrap()
}

fn turn(root: &Path, reference: &str) -> Output {
    cli(root, &["turn", "steps", "--from-step", reference])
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

fn insert(
    db: &Connection,
    id: &str,
    turn: Option<&str>,
    seq: Option<i64>,
    kind: &str,
    hash: Option<&str>,
) {
    let direction = match kind {
        "Prose" | "ToolCall" => "response",
        _ => "request",
    };
    db.execute(
        "INSERT INTO step (step_id, turn_id, seq, kind, content_hash, session_id, direction, provenance)
         VALUES (?1, ?2, ?3, ?4, ?5, 'session', ?6, 'observed')",
        params![id, turn, seq, kind, hash, direction],
    ).unwrap();
}

#[test]
fn follows_a_listed_occurrence_to_its_turn_and_reads_its_tool_result() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let store = Store::open(root).unwrap();
    let db = Connection::open(root.join("store.db")).unwrap();
    let first = store.put("section", b"first?").unwrap();
    let second = store.put("section", b"second?").unwrap();
    let call = store.put("section", b"read").unwrap();
    let result = store.put("section", b"OK\n").unwrap();
    let answer = store.put("section", b"hello").unwrap();
    insert(
        &db,
        "first-question",
        Some("first"),
        Some(1),
        "UserMessage",
        Some(&first),
    );
    insert(
        &db,
        "first-answer",
        Some("first"),
        Some(2),
        "Prose",
        Some(&answer),
    );
    for (id, seq, kind, hash) in [
        ("answer", 4, "Prose", Some(&answer)),
        ("context", 0, "UserContext", None),
        ("result", 3, "ToolResult", Some(&result)),
        ("question", 1, "UserMessage", Some(&second)),
        ("call", 2, "ToolCall", Some(&call)),
    ] {
        insert(
            &db,
            id,
            Some("second"),
            Some(seq),
            kind,
            hash.map(String::as_str),
        );
    }

    let listing = String::from_utf8(stdout(cli(root, &["step", "list"]))).unwrap();
    let expected_answer = format!("$Prose:answer:{answer}");
    let reference = listing
        .lines()
        .find(|&line| line == expected_answer)
        .unwrap();
    let timeline = String::from_utf8(stdout(turn(root, reference))).unwrap();
    let expected = format!(
        "0\tUserContext\t-\n\
         1\tUserMessage\t$UserMessage:question:{second}\n\
         2\tToolCall\t$ToolCall:call:{call}\n\
         3\tToolResult\t$ToolResult:result:{result}\n\
         4\tProse\t{reference}\n"
    );
    assert_eq!(timeline, expected);
    let tool_result = timeline.lines().nth(3).unwrap().split('\t').nth(2).unwrap();
    assert_eq!(
        stdout(cli(root, &["step", "content", tool_result])),
        b"OK\n"
    );

    let turn = turn_steps_from_step(root, reference).unwrap();
    assert_eq!(turn.turn_id, "second");
    assert_eq!(
        turn.steps
            .iter()
            .map(|s| s.step_id.as_str())
            .collect::<Vec<_>>(),
        ["context", "question", "call", "result", "answer"]
    );
    assert!(turn.steps[0].content_reference.is_none());
}

#[test]
fn orders_all_members_including_tied_and_missing_sequences() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let _store = Store::open(root).unwrap();
    let db = Connection::open(root.join("store.db")).unwrap();
    let hash = "a".repeat(64);
    insert(&db, "anchor", Some("t"), Some(0), "Prose", Some(&hash));
    for id in ["z", "a"] {
        insert(&db, id, Some("t"), None, "UserContext", None);
    }
    for n in (1..=24).rev() {
        insert(
            &db,
            &format!("step-{n:02}"),
            Some("t"),
            Some((n + 1) / 2),
            "Prose",
            Some(&hash),
        );
    }
    let reference = format!("$Prose:anchor:{hash}");
    let mut expected = format!("0\tProse\t{reference}\n");
    for n in 1..=24 {
        expected.push_str(&format!(
            "{}\tProse\t$Prose:step-{n:02}:{hash}\n",
            (n + 1) / 2
        ));
    }
    expected.push_str("-\tUserContext\t-\n-\tUserContext\t-\n");
    assert_eq!(stdout(turn(root, &reference)), expected.as_bytes());
    let steps = turn_steps_from_step(root, &reference).unwrap().steps;
    assert_eq!((&steps[25].step_id[..], &steps[26].step_id[..]), ("a", "z"));
}

#[test]
fn distinguishes_unknown_occurrences_from_missing_membership() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let store = Store::open(root).unwrap();
    let db = Connection::open(root.join("store.db")).unwrap();
    let hash = store.put("section", b"hello").unwrap();
    insert(&db, "answer", None, None, "Prose", Some(&hash));
    for reference in [
        format!("$ToolCall:answer:{hash}"),
        format!("$Prose:other:{hash}"),
        format!("$Prose:answer:{}", "0".repeat(64)),
    ] {
        assert_error(turn(root, &reference), 1, "no recorded step matches");
    }
    assert_error(
        turn(root, &format!("$Prose:answer:{hash}")),
        1,
        "has no recorded turn",
    );
    assert_error(cli(root, &["turn", "steps"]), 2, "--from-step");
}

#[test]
fn rejects_malformed_references_before_opening_a_missing_store() {
    let dir = tempdir().unwrap();
    let root = dir.path().join("missing");
    assert_error(turn(&root, "invalid"), 1, "expected a step reference");
    assert_error(turn(&root, "$Prose:answer:bad"), 1, "SHA-256");
    assert_error(
        turn(&root, &format!("$Prose:answer:{}", "0".repeat(64))),
        1,
        "store.db",
    );
    assert!(!root.exists());
}

#[test]
fn malformed_members_leave_stdout_empty() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let store = Store::open(root).unwrap();
    let db = Connection::open(root.join("store.db")).unwrap();
    let hash = store.put("section", b"hello").unwrap();
    insert(&db, "answer", Some("t"), Some(0), "Prose", Some(&hash));
    let reference = format!("$Prose:answer:{hash}");
    for (kind, hash, error) in [
        ("Prose", Some("invalid"), "invalid content hash"),
        ("UserContext\nbad", None, "invalid step reference field"),
    ] {
        insert(&db, "bad", Some("t"), Some(1), kind, hash);
        assert_error(turn(root, &reference), 1, error);
        db.execute("DELETE FROM step WHERE step_id = 'bad'", [])
            .unwrap();
    }
}

#[test]
fn reads_an_unindexed_store_without_migrating_it() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let store = Store::open(root).unwrap();
    let db = Connection::open(root.join("store.db")).unwrap();
    let hash = store.put("section", b"hello").unwrap();
    insert(&db, "answer", Some("t"), Some(1), "Prose", Some(&hash));
    let reference = format!("$Prose:answer:{hash}");
    let expected = stdout(turn(root, &reference));
    db.execute("DROP INDEX step_by_turn", []).unwrap();
    assert_eq!(stdout(turn(root, &reference)), expected);
    let indexes: i64 = db
        .query_row(
            "SELECT count(*) FROM pragma_index_list('step') WHERE name = 'step_by_turn'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(indexes, 0);
}

#[test]
fn reports_a_missing_step_table_in_a_blob_only_store() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let store = Store::open(root).unwrap();
    let db = Connection::open(root.join("store.db")).unwrap();
    let hash = store.put("section", b"hello").unwrap();
    db.execute("DROP TABLE step", []).unwrap();
    assert_error(
        turn(root, &format!("$Prose:answer:{hash}")),
        1,
        "no such table: step",
    );
}
