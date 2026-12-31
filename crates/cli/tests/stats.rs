use std::path::Path;

use rusqlite::{Connection, params};
use tempfile::{TempDir, tempdir};
use threadline_store::Store;

mod common;
use common::{assert_error, cli, stdout};

const DAY: i64 = 24 * 60 * 60 * 1_000_000;

fn read(root: &Path, args: &[&str]) -> String {
    String::from_utf8(stdout(cli(root, args))).unwrap()
}

fn store_stats(root: &Path) -> String {
    read(root, &["store", "stats"])
}

fn session_stats(root: &Path, id: &str) -> String {
    read(root, &["session", "stats", "--session-id", id])
}

fn value<'a>(stats: &'a str, name: &str) -> &'a str {
    stats
        .lines()
        .find_map(|line| line.strip_prefix(name)?.strip_prefix('\t'))
        .unwrap_or_else(|| panic!("no {name} in {stats}"))
}

fn models(stats: &str) -> Vec<&str> {
    stats
        .lines()
        .filter_map(|line| line.strip_prefix("model responses\t"))
        .collect()
}

fn store() -> (TempDir, Connection) {
    let dir = tempdir().unwrap();
    drop(Store::open(dir.path()).unwrap());
    let db = Connection::open(dir.path().join("store.db")).unwrap();
    db.execute_batch(
        "INSERT INTO session (session_id, started_ts_us, last_ts_us)
         VALUES ('one', 1, 1), ('two', 2, 2);",
    )
    .unwrap();
    (dir, db)
}

/// One step of a response in session `one`.
fn step(db: &Connection, id: &str, exchange: &str, ts: i64, prompt: Option<i64>) {
    db.execute(
        "INSERT INTO step (step_id, session_id, kind, direction, provenance, ts_us, exchange_id,
                           response_id, served_model, prompt_tokens)
         VALUES (?1, 'one', 'Prose', 'response', 'observed', ?3, ?2, 'same', 'm', ?4)",
        params![id, exchange, ts, prompt],
    )
    .unwrap();
}

fn update(db: &Connection, exchange: &str, columns: &str) {
    let sql = format!("UPDATE step SET {columns} WHERE exchange_id = ?1");
    assert_ne!(db.execute(&sql, [exchange]).unwrap(), 0);
}

#[test]
fn an_empty_store_has_no_tokens_and_no_models() {
    let dir = tempdir().unwrap();
    let _store = Store::open(dir.path()).unwrap();
    assert_eq!(
        store_stats(dir.path()),
        "sessions\t0\nsections\t0\ncontext entries\t0\nblobs\t0\nblob bytes\t0\n\
         turns\t0\nsteps\t0\ntool calls\t0\nrecalled tool calls\t0\ntool results\t0\n\
         responses\t0\nresponses without usage\t0\nprompt tokens\t-\ncompletion tokens\t-\n\
         total tokens\t-\nreasoning tokens\t-\ncached tokens\t-\ncache write tokens\t-\n"
    );
}

#[test]
fn counts_each_exchange_once_whatever_its_steps_and_response_id() {
    let (dir, db) = store();
    // Two responses with the same ID, with their steps mixed in time.
    step(&db, "a1", "a", 1, Some(10));
    step(&db, "b1", "b", 2, Some(100));
    step(&db, "a2", "a", 3, Some(10));
    step(&db, "b2", "b", 4, Some(100));
    // Two responses without an ID.
    step(&db, "c1", "c", 5, Some(1000));
    step(&db, "d1", "d", 5, Some(1000));
    for exchange in ["c", "d"] {
        update(&db, exchange, "response_id = NULL");
    }
    // Recovered history.
    step(&db, "h1", "h", 6, Some(5));
    update(&db, "h", "direction = 'request', provenance = 'recalled'");

    for stats in [store_stats(dir.path()), session_stats(dir.path(), "one")] {
        assert_eq!(value(&stats, "steps"), "7");
        assert_eq!(value(&stats, "responses"), "4");
        assert_eq!(value(&stats, "prompt tokens"), "2110");
        assert_eq!(models(&stats), ["m\t4"]);
    }
    let other = session_stats(dir.path(), "two");
    assert_eq!(value(&other, "steps"), "0");
    assert_eq!(value(&other, "responses"), "0");
    assert_eq!(value(&other, "prompt tokens"), "-");
}

#[test]
fn adds_reported_counts_and_keeps_missing_ones_apart_from_zero() {
    let (dir, db) = store();
    step(&db, "a", "a", 1, None);
    let stats = store_stats(dir.path());
    assert_eq!(value(&stats, "responses"), "1");
    assert_eq!(value(&stats, "responses without usage"), "1");
    assert_eq!(value(&stats, "total tokens"), "-");

    // The total is the sum of its parts only when both were reported.
    step(&db, "b", "b", 2, Some(10));
    let stats = store_stats(dir.path());
    assert_eq!(value(&stats, "responses without usage"), "1");
    assert_eq!(value(&stats, "prompt tokens"), "10");
    assert_eq!(value(&stats, "total tokens"), "-");
    update(&db, "b", "completion_tokens = 2, reasoning_tokens = 0");
    let stats = store_stats(dir.path());
    assert_eq!(value(&stats, "total tokens"), "12");
    assert_eq!(value(&stats, "reasoning tokens"), "0");
    assert_eq!(value(&stats, "cached tokens"), "-");

    // A reported total is kept as it is.
    step(&db, "c", "c", 3, Some(100));
    update(
        &db,
        "c",
        "completion_tokens = 20, total_tokens = 125, reasoning_tokens = 7, cached_tokens = 60,
         cache_write_tokens = 30",
    );
    // One count is enough for a response to have a usage.
    step(&db, "d", "d", 4, None);
    update(&db, "d", "cache_write_tokens = 1");
    let stats = store_stats(dir.path());
    let usage = &stats[stats.find("responses\t").unwrap()..];
    assert_eq!(
        usage,
        "responses\t4\nresponses without usage\t1\nprompt tokens\t110\ncompletion tokens\t22\n\
         total tokens\t137\nreasoning tokens\t7\ncached tokens\t60\ncache write tokens\t31\n\
         model responses\tm\t4\n"
    );
}

#[test]
fn adds_cache_writes_by_duration_only_without_a_reported_total() {
    let (dir, db) = store();
    step(&db, "a1", "a", 1, None);
    step(&db, "a2", "a", 1, None);
    for (columns, expected) in [
        (
            "cache_write_5m_tokens = 60, cache_write_1h_tokens = 40",
            "100",
        ),
        ("cache_write_5m_tokens = NULL", "40"),
        (
            "cache_write_5m_tokens = 60, cache_write_1h_tokens = NULL",
            "60",
        ),
        ("cache_write_tokens = 0", "0"),
        ("cache_write_tokens = 70, cache_write_1h_tokens = 5", "70"),
    ] {
        update(&db, "a", columns);
        for stats in [
            store_stats(dir.path()),
            session_stats(dir.path(), "one"),
            read(dir.path(), &["store", "stats", "--day", "1970-01-01"]),
        ] {
            assert_eq!(value(&stats, "cache write tokens"), expected, "{columns}");
            assert_eq!(value(&stats, "responses without usage"), "0", "{columns}");
        }
    }
}

#[test]
fn counts_rows_and_tells_observed_recalled_and_provider_tools_apart() {
    let (dir, db) = store();
    db.execute_batch(
        "INSERT INTO turn (turn_id, session_id, seq, kind, status, started_ts_us)
         VALUES ('t1', 'one', 0, 'work', 'completed', 1), ('t2', 'one', 1, 'work', 'completed', 2),
                ('t3', 'one', 2, 'work', 'active', 3), ('t4', 'two', 0, 'work', 'active', 4);
         INSERT INTO step (step_id, turn_id, session_id, kind, direction, provenance, exchange_id)
         VALUES ('call', 't1', 'one', 'ToolCall', 'response', 'observed', 'a'),
                ('old', 't1', 'one', 'ToolCall', 'request', 'recalled', 'a'),
                ('result', 't1', 'one', 'ToolResult', 'request', 'observed', 'b'),
                ('hosted', 't1', 'one', 'ProviderToolCall', 'response', 'observed', 'b'),
                ('output', 't1', 'one', 'ProviderToolResult', 'response', 'observed', 'b'),
                ('open2', 't2', 'one', 'UserContext', 'request', 'observed', 'c'),
                ('open3', 't3', 'one', 'UserContext', 'request', 'observed', 'd'),
                ('open4', 't4', 'two', 'UserContext', 'request', 'observed', 'e');
         INSERT INTO section (section_id, step_id, position, kind)
         VALUES ('system', 'open2', 0, 'SystemPrompt');
         INSERT INTO context_entry
             (context_entry_id, step_id, position, kind, target_id, content_hash, provenance)
         VALUES ('e1', 'open2', 0, 'ToolCall', 'call', 'x', 'recalled'),
                ('e2', 'open2', 1, 'ToolResult', 'result', 'x', 'recalled'),
                ('e3', 'open3', 0, 'ToolCall', 'call', 'x', 'recalled'),
                ('e4', 'open4', 0, 'ToolCall', 'call', 'x', 'recalled');",
    )
    .unwrap();
    let blobs = Store::open(dir.path()).unwrap();
    blobs.put("text", b"four").unwrap();
    blobs.put("text", b"seven..").unwrap();

    let stats = store_stats(dir.path());
    assert!(
        stats.starts_with(
            "sessions\t2\nsections\t1\ncontext entries\t4\nblobs\t2\nblob bytes\t11\n\
             turns\t4\nsteps\t8\ntool calls\t1\nrecalled tool calls\t3\ntool results\t1\n"
        ),
        "{stats}"
    );
    let stats = session_stats(dir.path(), "one");
    assert!(
        stats.starts_with(
            "turns\t3\nsteps\t7\ntool calls\t1\nrecalled tool calls\t2\ntool results\t1\n\
             responses\t2\n"
        ),
        "{stats}"
    );
}

#[test]
fn a_day_covers_its_first_and_last_microsecond_in_utc() {
    let (dir, db) = store();
    let day = 20_000 * DAY;
    step(&db, "before", "before", day - 1, Some(1));
    step(&db, "first", "first", day, Some(10));
    step(&db, "last", "last", day + DAY - 1, Some(100));
    step(&db, "after", "after", day + DAY, Some(1000));
    let day_stats = |day: &str| read(dir.path(), &["store", "stats", "--day", day]);
    for (day, prompt) in [
        ("2024-10-03", "1"),
        ("2024-10-04", "110"),
        ("2024-10-05", "1000"),
        ("2024-10-06", "-"),
    ] {
        let stats = day_stats(day);
        assert!(stats.starts_with("responses\t"), "{stats}");
        assert_eq!(value(&stats, "prompt tokens"), prompt, "{day}");
    }
    assert_eq!(models(&day_stats("2024-10-04")), ["m\t2"]);
    assert_eq!(models(&day_stats("2024-10-06")), <[&str; 0]>::default());

    step(&db, "final", "final", 253_402_300_799_999_999, Some(7));
    assert_eq!(value(&day_stats("9999-12-31"), "prompt tokens"), "7");

    for invalid in ["2026-02-30", "2026-2-3", "now", "2024-10-04 12:00", ""] {
        let output = cli(dir.path(), &["store", "stats", "--day", invalid]);
        assert_error(output, 1, "is not a date in the form YYYY-MM-DD");
    }
}

#[test]
fn orders_models_by_responses_and_then_by_name() {
    let (dir, db) = store();
    for (n, model) in ["b", "z", "a", "z", "tab\tname"].iter().enumerate() {
        let id = n.to_string();
        step(&db, &id, &id, 1, Some(1));
        let sql = "UPDATE step SET served_model = ?1 WHERE step_id = ?2";
        db.execute(sql, [*model, &id]).unwrap();
    }
    step(&db, "unnamed", "unnamed", 1, Some(1));
    update(&db, "unnamed", "served_model = NULL");
    step(&db, "blank", "blank", 1, Some(1));
    update(&db, "blank", "served_model = ''");
    let expected = ["-\t2", "z\t2", "a\t1", "b\t1", "tab\\tname\t1"];
    assert_eq!(models(&store_stats(dir.path())), expected);
    assert_eq!(models(&session_stats(dir.path(), "one")), expected);
}

#[test]
fn rejects_unknown_sessions_and_missing_stores() {
    let (dir, _db) = store();
    let stats = |root: &Path, id: &str| cli(root, &["session", "stats", "--session-id", id]);
    let message = "no recorded session matches unknown";
    assert_error(stats(dir.path(), "unknown"), 1, message);
    assert_error(stats(dir.path(), ""), 1, "invalid session ID");
    assert_error(cli(dir.path(), &["session", "stats"]), 2, "--session-id");

    let missing = dir.path().join("missing");
    assert_error(stats(&missing, "one"), 1, "store.db");
    assert_error(cli(&missing, &["store", "stats"]), 1, "store.db");
    assert!(!missing.exists());
}
