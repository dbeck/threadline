mod common;

use std::fs;
use std::path::Path;
use std::process::Output;

use common::{assert_error, cli, stdout};
use rusqlite::{Connection, params};
use tempfile::tempdir;
use threadline_store::{Store, turn_sections_by_id};

fn open(root: &Path) -> (Store, Connection) {
    let store = Store::open(root).unwrap();
    let db = Connection::open(root.join("store.db")).unwrap();
    db.execute_batch(
        "INSERT INTO turn(turn_id, session_id, seq, kind, status, started_ts_us) VALUES
         ('past','s',0,'work','completed',1), ('current','s',1,'work','completed',2);
         INSERT INTO step(step_id, turn_id, session_id, kind, direction, provenance) VALUES
         ('opening','current','s','UserContext','request','observed'),
         ('message','current','s','UserMessage','request','observed'),
         ('earlier','past','s','UserContext','request','observed');",
    )
    .unwrap();
    (store, db)
}

fn insert(db: &Connection, owner: &str, id: &str, pos: i64, kind: &str, hash: Option<&str>) {
    db.execute(
        "INSERT INTO section(step_id, section_id, position, kind, content_hash)
         VALUES (?1, ?2, ?3, ?4, ?5)",
        params![owner, id, pos, kind, hash],
    )
    .unwrap();
}

fn sections(root: &Path, id: &str) -> Output {
    cli(root, &["turn", "sections", "--turn-id", id])
}

fn content(root: &Path, reference: &str) -> Output {
    cli(root, &["section", "content", reference])
}

#[test]
fn follows_a_listed_turn_to_its_original_prompt_and_tools() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let (store, db) = open(root);
    let system = b"initial system";
    let tools =
        br#"[{"function":{"name":"read","parameters":{"type":"object"}},"type":"function"}]"#;
    let system_hash = store.put("text", system).unwrap();
    let tools_hash = store.put("params", tools).unwrap();
    insert(
        &db,
        "opening",
        "tools",
        1,
        "ToolDefinitions",
        Some(&tools_hash),
    );
    insert(
        &db,
        "opening",
        "prompt",
        0,
        "SystemPrompt",
        Some(&system_hash),
    );
    insert(&db, "earlier", "old", 0, "SystemPrompt", Some(&system_hash));
    insert(&db, "message", "part", 0, "Conversation", Some(&tools_hash));
    let listed = String::from_utf8(stdout(cli(
        root,
        &[
            "turn",
            "list",
            "--kind",
            "work",
            "--status",
            "completed",
            "--limit",
            "1",
        ],
    )))
    .unwrap();
    assert_eq!(listed, "current\ts\t1\twork\tcompleted\n");
    let id = listed.split_once('\t').unwrap().0;
    let rows = String::from_utf8(stdout(sections(root, id))).unwrap();
    assert_eq!(
        rows,
        format!(
            "0\tSystemPrompt\t$SystemPrompt:prompt:{system_hash}\n1\tToolDefinitions\t$ToolDefinitions:tools:{tools_hash}\n"
        )
    );
    for (row, bytes) in rows.lines().zip([system.as_slice(), tools.as_slice()]) {
        let reference = row.split('\t').nth(2).unwrap();
        assert_eq!(stdout(content(root, reference)), bytes);
    }
    assert_eq!(
        stdout(content(root, &format!("$Conversation:part:{tools_hash}"))),
        tools
    );
}

#[test]
fn preserves_occurrences_with_tied_positions_shared_bytes_or_no_hash() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let (store, db) = open(root);
    let bytes = "café\nλ".as_bytes();
    let hash = store.put("text", bytes).unwrap();
    let empty = store.put("text", b"").unwrap();
    for id in ["second", "first"] {
        insert(&db, "opening", id, 0, "SystemPrompt", Some(&hash));
    }
    insert(&db, "opening", "empty", 1, "ProviderContext", Some(&empty));
    insert(&db, "opening", "marker", 2, "Boundary", None);
    let result = turn_sections_by_id(root, "current").unwrap();
    assert_eq!(result.turn_id, "current");
    assert_eq!(result.context_step_id, "opening");
    let ids: Vec<_> = result
        .sections
        .iter()
        .map(|s| s.section_id.as_str())
        .collect();
    assert_eq!(ids, ["first", "second", "empty", "marker"]);
    let marker = &result.sections[3];
    assert_eq!(
        (
            marker.position,
            marker.kind.as_str(),
            &marker.content_reference
        ),
        (2, "Boundary", &None)
    );
    let first = format!("$SystemPrompt:first:{hash}");
    let second = format!("$SystemPrompt:second:{hash}");
    let empty_ref = format!("$ProviderContext:empty:{empty}");
    let expected = format!(
        "0\tSystemPrompt\t{first}\n0\tSystemPrompt\t{second}\n1\tProviderContext\t{empty_ref}\n2\tBoundary\t-\n"
    );
    assert_eq!(stdout(sections(root, "current")), expected.as_bytes());
    for reference in [first, second] {
        assert_eq!(stdout(content(root, &reference)), bytes);
    }
    assert!(stdout(content(root, &empty_ref)).is_empty());
}

#[test]
fn requires_an_exact_occurrence_in_the_requested_table() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let (store, db) = open(root);
    let hash = store.put("text", b"shared").unwrap();
    let other = store.put("text", b"other").unwrap();
    insert(&db, "opening", "part", 0, "SystemPrompt", Some(&hash));
    db.execute(
        "UPDATE step SET content_hash=?1 WHERE step_id='message'",
        [&hash],
    )
    .unwrap();
    for reference in [
        format!("$UserMessage:message:{hash}"),
        format!("$SystemPrompt:message:{hash}"),
        format!("$UserMessage:part:{hash}"),
        format!("$SystemPrompt:part:{other}"),
    ] {
        assert_error(content(root, &reference), 1, "no indexed content matches");
    }
    assert_error(
        cli(
            root,
            &["step", "content", &format!("$SystemPrompt:part:{hash}")],
        ),
        1,
        "no indexed content matches",
    );
}

#[test]
fn corrupt_rows_fail_before_any_listing_is_printed() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let (_store, db) = open(root);
    insert(&db, "opening", "first", 0, "SystemPrompt", None);
    for (assignment, expected) in [
        ("section_id='bad:id'", "invalid section reference field"),
        ("kind=char(9)", "invalid section reference field"),
        ("content_hash=''", "invalid content hash"),
        ("position='last'", "position"),
    ] {
        insert(&db, "opening", "last", 9, "ToolDefinitions", None);
        db.execute(
            &format!("UPDATE section SET {assignment} WHERE section_id='last'"),
            [],
        )
        .unwrap();
        assert_error(sections(root, "current"), 1, expected);
        db.execute("DELETE FROM section WHERE section_id!='first'", [])
            .unwrap();
    }
}

#[test]
fn inconsistent_section_or_blob_metadata_leaves_stdout_empty() {
    for (change, message) in [
        ("UPDATE section SET bytes=42", "size mismatch for section"),
        ("UPDATE blob SET path='../wrong'", "path mismatch"),
        ("UPDATE blob SET codec='other'", "unsupported blob codec"),
        ("UPDATE blob SET bytes=-1", "negative size"),
        ("UPDATE blob SET bytes=4", "size mismatch for blob"),
        ("DELETE FROM blob", "no indexed content matches"),
    ] {
        let dir = tempdir().unwrap();
        let root = dir.path();
        let (store, db) = open(root);
        let hash = store.put("text", b"one").unwrap();
        insert(&db, "opening", "prompt", 0, "SystemPrompt", Some(&hash));
        db.execute(change, []).unwrap();
        assert_error(
            content(root, &format!("$SystemPrompt:prompt:{hash}")),
            1,
            message,
        );
    }
}

#[test]
fn content_detects_file_damage_while_the_listing_remains_readable() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let (store, db) = open(root);
    let hash = store.put("text", b"one").unwrap();
    insert(&db, "opening", "prompt", 0, "SystemPrompt", Some(&hash));
    let reference = format!("$SystemPrompt:prompt:{hash}");
    db.execute("UPDATE section SET bytes=3", []).unwrap();
    assert_eq!(stdout(content(root, &reference)), b"one");
    let path: String = db
        .query_row("SELECT path FROM blob", [], |row| row.get(0))
        .unwrap();
    let path = root.join("blobs").join(path);
    fs::write(&path, b"longer").unwrap();
    assert_error(content(root, &reference), 1, "size mismatch for blob");
    fs::write(&path, b"two").unwrap();
    assert_error(content(root, &reference), 1, "hash mismatch");
    fs::remove_file(path).unwrap();
    assert_error(content(root, &reference), 1, "read blob");
    assert!(stdout(sections(root, "current")).ends_with(format!("{reference}\n").as_bytes()));
}

#[test]
fn reports_lookup_and_schema_errors_without_repairing_the_store() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let (store, db) = open(root);
    assert_error(
        sections(root, "unknown"),
        1,
        "no recorded turn matches unknown",
    );
    assert!(stdout(sections(root, "current")).is_empty());
    db.execute(
        "UPDATE step SET kind='UserContext' WHERE step_id='message'",
        [],
    )
    .unwrap();
    assert_error(
        sections(root, "current"),
        1,
        "turn current has multiple opening context steps",
    );
    db.execute("DELETE FROM step WHERE turn_id='current'", [])
        .unwrap();
    assert_error(
        sections(root, "current"),
        1,
        "turn current has no opening context",
    );
    let hash = store.put("params", b"{}").unwrap();
    insert(
        &db,
        "earlier",
        "provider",
        0,
        "ProviderContext",
        Some(&hash),
    );
    let reference = format!("$ProviderContext:provider:{hash}");
    db.execute_batch("DROP INDEX section_by_step; DROP TABLE context_entry")
        .unwrap();
    assert_eq!(
        stdout(sections(root, "past")),
        format!("0\tProviderContext\t{reference}\n").as_bytes()
    );
    assert_eq!(stdout(content(root, &reference)), b"{}");
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM sqlite_schema WHERE name='section_by_step'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );
    db.execute("DROP TABLE section", []).unwrap();
    assert_error(sections(root, "past"), 1, "no such table: section");
    assert_error(content(root, &reference), 1, "no such table: section");
    db.execute("DROP TABLE step", []).unwrap();
    assert_error(sections(root, "past"), 1, "no such table: step");
    db.execute("DROP TABLE turn", []).unwrap();
    assert_error(sections(root, "past"), 1, "no such table: turn");
}

#[test]
fn checks_arguments_before_opening_a_missing_store() {
    let dir = tempdir().unwrap();
    let root = dir.path().join("absent");
    let hash = "a".repeat(64);
    for (reference, expected) in [
        ("id".to_string(), "expected a section reference"),
        (format!("$kind::{hash}"), "invalid section reference field"),
        (format!("$:id:{hash}"), "invalid section reference field"),
        (
            format!("$kind:bad\nid:{hash}"),
            "invalid section reference field",
        ),
        (
            format!("$kind:id:{}", hash.to_uppercase()),
            "lowercase SHA-256",
        ),
        (format!("$kind:id:{hash}:extra"), "lowercase SHA-256"),
    ] {
        assert_error(content(&root, &reference), 1, expected);
    }
    assert_error(content(&root, &format!("$kind:id:{hash}")), 1, "store.db");
    assert_error(sections(&root, "current"), 1, "store.db");
    assert_error(sections(&root, ""), 1, "invalid turn ID");
    assert_error(cli(&root, &["turn", "sections"]), 2, "Usage:");
    assert_error(cli(&root, &["section", "content"]), 2, "Usage:");
    assert!(!root.exists());
}
