use std::fs;
use std::path::{Path, PathBuf};

use rusqlite::{Connection, params};
use tempfile::{TempDir, tempdir};
use threadline_store::Store;

mod common;
use common::{assert_error, cli, stdout};

struct Fixture {
    dir: TempDir,
    store: Store,
    db: Connection,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        let db = Connection::open(dir.path().join("store.db")).unwrap();
        Self { dir, store, db }
    }

    fn root(&self) -> &Path {
        self.dir.path()
    }

    /// Records a step and returns its content reference.
    fn step(&self, id: &str, session: &str, time: Option<i64>, content: &[u8]) -> String {
        let hash = self.store.put("text", content).unwrap();
        self.db
            .execute(
                "INSERT INTO step (step_id, turn_id, session_id, kind, direction, provenance,
                                   content_hash, ts_us, exchange_id)
                 VALUES (?1, 'turn', ?2, 'Prose', 'response', 'observed', ?3, ?4, 'x')",
                params![id, session, hash, time],
            )
            .unwrap();
        format!("$Prose:{id}:{hash}")
    }

    fn search(&self, args: &[&str]) -> String {
        let args = [&["step", "search"], args].concat();
        String::from_utf8(stdout(cli(self.root(), &args))).unwrap()
    }

    fn found(&self, args: &[&str]) -> Vec<String> {
        self.search(args)
            .lines()
            .map(|line| line.split(':').nth(1).unwrap().to_owned())
            .collect()
    }

    fn blob(&self, reference: &str) -> PathBuf {
        let hash = reference.rsplit(':').next().unwrap();
        self.root()
            .join("blobs")
            .join(&hash[..2])
            .join(&hash[2..4])
            .join(hash)
    }
}

#[test]
fn finds_steps_in_both_directions_newest_first() {
    let fixture = Fixture::new();
    fixture.step("unknown", "a", None, b"the needle");
    fixture.step("tied-b", "a", Some(5), b"the needle");
    fixture.step("tied-a", "b", Some(5), b"needle too");
    fixture.step("other", "a", Some(8), b"Needle");
    let newest = fixture.step("newest", "a", Some(9), b"one needle, two needles");
    fixture
        .db
        .execute_batch(
            "UPDATE step SET direction = 'request', turn_id = NULL WHERE step_id = 'newest';
             INSERT INTO step (step_id, session_id, kind, direction, provenance, ts_us, exchange_id)
             VALUES ('context', 'a', 'UserContext', 'request', 'observed', 10, 'x');",
        )
        .unwrap();

    let output = fixture.search(&["needle"]);
    let first = output.lines().next().unwrap();
    assert_eq!(
        first,
        format!("{newest}\t-\trequest\tone needle, two needles")
    );
    assert!(
        output
            .lines()
            .nth(1)
            .unwrap()
            .ends_with("\tturn\tresponse\tneedle too")
    );
    assert_eq!(
        fixture.found(&["needle"]),
        ["newest", "tied-a", "tied-b", "unknown"]
    );
    assert_eq!(
        fixture.found(&["needle", "--limit", "2"]),
        ["newest", "tied-a"]
    );
    assert_eq!(
        fixture.found(&["needle", "--session-id", "a"]),
        ["newest", "tied-b", "unknown"]
    );
    assert_eq!(fixture.found(&["needle", "--session-id", "b"]), ["tied-a"]);
    assert_eq!(fixture.found(&["Needle"]), ["other"]);
    assert_eq!(fixture.search(&["absent"]), "");
    assert_eq!(fixture.search(&["needle", "--session-id", "absent"]), "");
}

#[test]
fn limits_the_search_to_the_newest_twenty_matches() {
    let fixture = Fixture::new();
    for n in 1..=22 {
        fixture.step(&format!("s{n}"), "s", Some(n), b"needle");
    }
    let expected: Vec<_> = (3..=22).rev().map(|n| format!("s{n}")).collect();
    assert_eq!(fixture.found(&["needle"]), expected);
}

#[test]
fn an_invalid_direction_leaves_stdout_empty() {
    let fixture = Fixture::new();
    fixture.step("valid", "s", Some(2), b"needle");
    fixture.step("bad", "s", Some(1), b"needle");
    for direction in ["outgoing", "", "response\n"] {
        fixture
            .db
            .execute(
                "UPDATE step SET direction = ?1 WHERE step_id = 'bad'",
                [direction],
            )
            .unwrap();
        let output = cli(fixture.root(), &["step", "search", "needle"]);
        assert_error(output, 1, "invalid direction");
    }
}

#[test]
fn matches_bytes_and_escapes_the_printed_excerpt() {
    let fixture = Fixture::new();
    let binary = fixture.step("binary", "s", Some(1), b"\xffneedle\0\x1b[2J\t\r\n\xc2\x9b");
    assert_eq!(
        fixture.search(&["needle"]),
        format!("{binary}\tturn\tresponse\t\u{fffd}needle\\u{{0}}\\u{{1b}}[2J\\t\\r\\n\\u{{9b}}\n")
    );
    assert_eq!(fixture.search(&["\u{fffd}"]), "");
    let output = stdout(cli(fixture.root(), &["step", "content", &binary]));
    assert_eq!(output, b"\xffneedle\0\x1b[2J\t\r\n\xc2\x9b");

    let long = format!("{}multi\nline{}", "a".repeat(5000), "b".repeat(20));
    fixture.step("long", "s", Some(2), long.as_bytes());
    let output = fixture.search(&["multi\nline"]);
    let expected = format!("\t…{}multi\\nline{}\n", "a".repeat(100), "b".repeat(20));
    assert!(output.ends_with(&expected), "{output}");
}

#[test]
fn missing_and_damaged_content_is_an_error() {
    let fixture = Fixture::new();
    fixture.step("valid", "s", Some(2), b"needle");
    let damaged = fixture.step("damaged", "s", Some(1), b"other");
    let search = || cli(fixture.root(), &["step", "search", "needle"]);
    assert_eq!(stdout(search()).iter().filter(|b| **b == b'\n').count(), 1);

    let path = fixture.blob(&damaged);
    fs::write(&path, b"OTHER").unwrap();
    assert_error(search(), 1, "hash mismatch");
    fs::remove_file(&path).unwrap();
    assert_error(search(), 1, "read blob");
}

#[test]
fn validates_usage_before_opening_the_store() {
    let dir = tempdir().unwrap();
    let missing = dir.path().join("missing");
    for args in [
        &["step", "search"][..],
        &["step", "search", ""],
        &["step", "search", "text", "--limit", "0"],
    ] {
        assert_error(cli(&missing, args), 2, "error:");
    }
    assert_error(cli(&missing, &["step", "search", "text"]), 1, "store.db");
    assert!(!missing.exists());
}
