mod attribution;
mod evidence;
mod model;
mod publication;

use super::*;
use crate::{EventBlob, canonical, schema};
use serde_json::{Value, json};
use tempfile::tempdir;

const ID: Uuid = Uuid::from_u128(0x01930000000070008000000000000001);
const OTHER: Uuid = Uuid::from_u128(0x01930000000070008000000000000002);
const T: i64 = 1_100_000;

fn count(db: &Connection, table: &str) -> i64 {
    db.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
        .unwrap()
}

fn inputs(db: &Connection, seq: i64) -> Result<Vec<ParsedEvent>> {
    let text: String = db.query_row(
        "SELECT inputs_json FROM parsed_change WHERE change_seq=?1",
        [seq],
        |r| r.get(0),
    )?;
    Ok(serde_json::from_str(&text)?)
}

fn issue() -> CaptureIssue {
    CaptureIssue {
        ts_us: T,
        stage: "request",
        kind: IssueKind::Unparsed,
        detail: "invalid JSON",
        candidates: vec![],
    }
}

fn raw_event(seq: u64, kind: &str, payload: Value) -> EventRecord<'_> {
    EventRecord {
        exchange_id: ID,
        sequence: seq,
        ts_us: T,
        type_name: kind,
        payload: payload.as_object().unwrap().clone(),
        blob: None,
    }
}

fn start() -> EventRecord<'static> {
    raw_event(
        0,
        raw::REQUEST_STARTED,
        json!({"method":"POST","path":"/","content_headers":{
        "content_type":null,"content_encoding":[],"content_length":null}}),
    )
}

fn chunk(seq: u64, offset: usize, bytes: &[u8]) -> EventRecord<'_> {
    let mut event = raw_event(
        seq,
        raw::REQUEST_CHUNK,
        json!({"offset":offset,"bytes":bytes.len()}),
    );
    event.blob = Some(EventBlob {
        kind: "chunk",
        role: "chunk",
        bytes,
    });
    event
}

fn identity() -> HarnessIdentity {
    HarnessIdentity {
        harness_id: "h".into(),
        source: "session_id".into(),
    }
}

fn started() -> ParsedEvent {
    ParsedEvent::ExchangeStarted {
        ts_us: 1_000_000,
        connection_id: Some(OTHER.to_string()),
        method: "POST".into(),
        path: Some("/v1/chat/completions".into()),
        protocol: "openai".into(),
        identity: Some(identity()),
        user_agent: None,
        sdk_fingerprint: None,
        retry_count: Some(0),
        anthropic_version: None,
        anthropic_beta: vec![],
    }
}

fn run(bytes: &[u8]) -> Run {
    Run {
        content_hash: blobs::hash(bytes),
        bytes: bytes.len() as i64,
        ..Default::default()
    }
}

fn message(role: &str, bytes: &[u8]) -> RequestMessage {
    RequestMessage {
        role: role.into(),
        content_hash: blobs::hash(bytes),
        bytes: bytes.len() as i64,
        runs: vec![run(bytes)],
        ..Default::default()
    }
}

fn call(index: i64, id: &str) -> Call {
    let text = canonical::call("read", "{ }");
    Call {
        provider_id: id.into(),
        index,
        name: "read".into(),
        content_hash: blobs::hash(text.as_bytes()),
        bytes: text.len() as i64,
        provider_type: None,
        extra_hash: None,
    }
}

fn request() -> ParsedCapture {
    let mut capture = ParsedCapture::new(ID, 3);
    capture.add_content("text", b"guide");
    capture.add_content("text", b"old");
    capture.add_content("text", b"a<think>b</think>c");
    capture.add_content("text", b"a");
    capture.add_content("text", b"b");
    capture.add_content("text", b"c");
    capture.add_content("call", b"read\n{}");
    capture.add_content("tool_output", b"ok\r\n");
    capture.add_content("tool_output", b"ok\n");
    capture.add_content("text", b"now");
    let mut answer = message("assistant", b"a<think>b</think>c");
    answer.runs = vec![
        run(b"a"),
        Run {
            inline: true,
            ..run(b"b")
        },
        run(b"c"),
    ];
    answer.calls = vec![call(0, "a"), call(1, "b")];
    let messages = vec![
        message("system", b"guide"),
        message("user", b"old"),
        answer,
        RequestMessage {
            tool_call_id: Some("a".into()),
            ..message("tool", b"ok\r\n")
        },
        RequestMessage {
            tool_call_id: Some("b".into()),
            ..message("tool", b"ok\n")
        },
        message("user", b"now"),
    ];
    capture.inputs.push(ParsedEvent::RequestComplete {
        ts_us: T,
        complete: true,
        body_bytes: 397,
        identity: Some(identity()),
        request: Some(Box::new(Request {
            messages,
            ..Default::default()
        })),
    });
    capture
}

#[test]
fn schema_and_checkpoint_are_checked_before_writing() -> Result<()> {
    let tmp = tempdir()?;
    let root = tmp.path();
    let mut store = ConversationStore::open(root)?;
    assert!(ConversationStore::open(root).is_err());
    assert_eq!(store.position, 0);
    store.record_issue(ID, 0, issue(), None)?;
    store.close()?;
    let lock = root.join("writer.lock");
    std::fs::remove_file(&lock)?;
    assert!(crate::list_raw_exchanges(root, 1)?.is_empty());
    assert!(!lock.exists());
    let db = Connection::open(root.join("store.db"))?;
    let state: Vec<u8> = db.query_row(
        "SELECT state FROM checkpoint WHERE id=1 AND format=1 AND last_change_seq=1",
        [],
        |r| r.get(0),
    )?;
    let state: Value = serde_json::from_slice(&state)?;
    assert_eq!(state["parser_version"], 1);
    assert_eq!(state["tracker_version"], 1);
    assert_eq!(state["tracker"]["sessions"], json!({}));
    for (sql, readable) in [
        ("DELETE FROM checkpoint", true),
        ("UPDATE checkpoint SET format=2", true),
        ("UPDATE checkpoint SET last_change_seq=9", true),
        ("UPDATE checkpoint SET state=x'00'", true),
        ("DELETE FROM meta WHERE key='parsed_change_head'", true),
        ("DELETE FROM meta WHERE key='schema_version'", false),
        (
            "UPDATE meta SET value='10' WHERE key='schema_version'",
            false,
        ),
        ("DROP TABLE session", false),
        ("CREATE TABLE unrelated(id TEXT)", false),
        ("ALTER TABLE step DROP COLUMN provider_id", false),
        ("ALTER TABLE event RENAME COLUMN payload TO bytes", false),
        (
            "DROP TABLE event; CREATE TABLE event(event_id TEXT,exchange_id TEXT NOT NULL,type TEXT NOT NULL,ts_us INTEGER NOT NULL,payload TEXT NOT NULL,blobs TEXT NOT NULL); CREATE INDEX event_by_type ON event(type,ts_us); CREATE INDEX event_by_exchange ON event(exchange_id,ts_us)",
            false,
        ),
        ("DROP INDEX parsed_change_by_exchange", false),
        (
            "DROP INDEX event_by_exchange; CREATE INDEX event_by_exchange ON event(ts_us,exchange_id)",
            false,
        ),
        (
            "CREATE TRIGGER stop BEFORE INSERT ON session BEGIN SELECT RAISE(ABORT,'test'); END",
            false,
        ),
    ] {
        let tmp = tempdir()?;
        let path = tmp.path();
        drop(ConversationStore::open(path)?);
        let db = Connection::open(path.join("store.db"))?;
        db.execute_batch(sql)?;
        std::fs::remove_file(path.join("writer.lock"))?;
        let version = || db.query_row("PRAGMA data_version", [], |r| r.get::<_, i64>(0));
        let before = version()?;
        assert!(ConversationStore::open(path).is_err(), "{sql}");
        assert_eq!(crate::verify(path).is_ok(), readable, "{sql}");
        assert!(!path.join("writer.lock").exists());
        assert_eq!(version()?, before);
    }
    Ok(())
}

#[test]
fn source_retries_are_checked_before_tracking_or_publication() -> Result<()> {
    let tmp = tempdir()?;
    let mut store = ConversationStore::open(tmp.path())?;
    let make_capture = || {
        let mut capture = ParsedCapture::new(ID, 1);
        capture.inputs = vec![
            ParsedEvent::ToolCall {
                ts_us: T,
                call: call(0, "a"),
            },
            ParsedEvent::ToolCall {
                ts_us: T,
                call: call(1, "b"),
            },
        ];
        capture.add_content("call", b"read\n{}");
        capture
    };
    assert_eq!(store.apply(ParsedCapture::new(ID, 0), None)?.0, None);
    let event = || Some(chunk(1, 0, b"read\n{}"));
    assert_eq!(store.apply(make_capture(), event())?.0, Some(1));
    assert_eq!(store.record_issue(OTHER, 0, issue(), None)?, 2);
    assert_eq!(store.apply(make_capture(), event())?.0, Some(1));
    assert_eq!(store.record_issue(OTHER, 0, issue(), None)?, 2);
    let mut next = make_capture();
    next.source_key = raw::event_id(&ID.to_string(), 2);
    assert_eq!(store.apply(next, None)?.0, Some(3));
    let db = &store.store.db;
    assert_eq!(count(db, "parsed_change"), 3);
    assert_eq!(count(db, "event"), 1);
    assert_eq!(count(db, "capture_issue"), 1);
    assert_eq!(count(db, "blob"), 1);
    assert_eq!(inputs(db, 1)?, make_capture().inputs);
    let mut different = make_capture();
    different.inputs.reverse();
    assert!(store.apply(different, event()).is_err());
    assert!(store.record_issue(OTHER, 1, issue(), None).is_err());
    drop(store);
    let mut store = ConversationStore::open(tmp.path())?;
    assert!(
        store
            .apply(make_capture(), Some(chunk(1, 0, b"changed")))
            .is_err()
    );
    assert!(
        !tmp.path()
            .join("blobs")
            .join(blobs::relative_path(&blobs::hash(b"changed"))?)
            .exists()
    );
    drop(store);
    let mut store = ConversationStore::open(tmp.path())?;
    let changed = CaptureIssue {
        detail: "different",
        ..issue()
    };
    assert!(store.record_issue(OTHER, 0, changed, None).is_err());
    Ok(())
}

#[test]
fn retention_changes_preserve_existing_exchanges_without_backfill() -> Result<()> {
    let tmp = tempdir()?;
    let root = tmp.path();
    let mut store = ConversationStore::open(root)?;
    store.record_issue(OTHER, 0, issue(), None)?;
    let mut begin = ParsedCapture::new(ID, 0);
    begin.inputs.push(started());
    store.apply(begin, Some(start()))?;
    drop(store);
    let last = Uuid::from_u128(0x01930000000070008000000000000003);
    ConversationStore::open(root)?.record_issue(last, 0, issue(), None)?;
    let mut event = start();
    event.exchange_id = OTHER;
    assert!(
        ConversationStore::open(root)?
            .record_issue(OTHER, 0, issue(), Some(event))
            .is_err()
    );
    let list = crate::list_raw_exchanges(root, 10)?;
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].exchange_id, ID.to_string());
    let db = schema::open_read_only(&root.join("store.db"))?;
    assert_eq!(count(&db, "parsed_change"), 4);
    assert!(matches!(
        inputs(&db, 3)?[..],
        [ParsedEvent::CaptureIssue { .. }]
    ));
    Ok(())
}

#[test]
fn any_insert_failure_rolls_back_the_whole_capture_and_leaves_adoptable_files() -> Result<()> {
    let tables = [
        "blob",
        "parsed_change",
        "session",
        "turn",
        "step",
        "section",
        "context_entry",
        "capture_issue",
        "event",
    ];
    for table in tables {
        let tmp = tempdir()?;
        let mut store = ConversationStore::open(tmp.path())?;
        let db = Connection::open(tmp.path().join("store.db"))?;
        db.execute_batch(&format!(
            "CREATE TRIGGER stop BEFORE INSERT ON {table} BEGIN SELECT RAISE(ABORT,'injected'); END"
        ))?;
        let apply = |store: &mut ConversationStore| {
            let mut capture = request();
            capture.inputs.insert(0, started());
            capture.issue(issue());
            store.apply(capture, Some(chunk(3, 0, b"raw")))
        };
        let err = apply(&mut store).unwrap_err();
        assert!(format!("{err:#}").contains("injected"), "{table} {err:#}");
        for name in tables {
            assert_eq!(
                count(&db, name),
                0,
                "{name} survived failure inserting {table}"
            );
        }
        let path = tmp
            .path()
            .join("blobs")
            .join(blobs::relative_path(&blobs::hash(b"guide"))?);
        assert_eq!(std::fs::read(path)?, b"guide");
        db.execute_batch("DROP TRIGGER stop")?;
        assert!(apply(&mut store).is_err());
        drop(store);
        let mut store = ConversationStore::open(tmp.path())?;
        assert_eq!(apply(&mut store)?.0, Some(1));
        assert_eq!(count(&db, "event"), 1);
        assert_eq!(count(&db, "capture_issue"), 1);
        assert_eq!(count(&db, "step"), 10);
        assert!(crate::verify(tmp.path())?.problems.is_empty());
    }
    Ok(())
}

#[test]
fn a_restarted_writer_cannot_resume_an_abandoned_exchange() -> Result<()> {
    let tmp = tempdir()?;
    let mut writer = ConversationStore::open(tmp.path())?;
    let mut begin = ParsedCapture::new(ID, 0);
    begin.inputs.push(started());
    writer.apply(begin, None)?;
    drop(writer);
    let mut writer = ConversationStore::open(tmp.path())?;
    let error = writer.apply(request(), None).unwrap_err();
    assert!(error.to_string().contains("after exchange completion"));
    assert_eq!(count(&writer.store.db, "parsed_change"), 2);
    assert_eq!(count(&writer.store.db, "capture_issue"), 1);
    assert_eq!(count(&writer.store.db, "session"), 0);
    Ok(())
}

#[test]
fn retrying_raw_only_cannot_introduce_a_parsed_capture() -> Result<()> {
    let tmp = tempdir()?;
    let mut writer = ConversationStore::open(tmp.path())?;
    for _ in 0..2 {
        let (seq, events) = writer.apply(ParsedCapture::new(ID, 0), Some(start()))?;
        assert!(seq.is_none() && events.is_empty());
    }
    assert!(writer.record_issue(ID, 0, issue(), None).is_err());
    drop(writer);
    let mut writer = ConversationStore::open(tmp.path())?;
    assert!(writer.record_issue(ID, 0, issue(), Some(start())).is_err());
    assert_eq!(count(&writer.store.db, "event"), 1);
    assert_eq!(count(&writer.store.db, "parsed_change"), 0);
    Ok(())
}

#[test]
fn mismatched_sources_and_missing_content_fail_before_publication() -> Result<()> {
    let tmp = tempdir()?;
    for (exchange, sequence) in [(OTHER, 3), (ID, 4)] {
        let mut writer = ConversationStore::open(tmp.path())?;
        let mut raw = chunk(sequence, 0, b"raw");
        raw.exchange_id = exchange;
        assert!(writer.apply(request(), Some(raw)).is_err());
    }
    let mut writer = ConversationStore::open(tmp.path())?;
    let mut capture = request();
    assert!(capture.content.remove(&blobs::hash(b"now")).is_some());
    capture.inputs.insert(0, started());
    assert!(writer.apply(capture, Some(chunk(3, 0, b"raw"))).is_err());
    assert_eq!(count(&writer.store.db, "event"), 0);
    assert_eq!(count(&writer.store.db, "parsed_change"), 0);
    assert_eq!(std::fs::read_dir(tmp.path().join("blobs"))?.count(), 0);
    Ok(())
}

#[test]
fn context_must_match_the_target_occurrence() -> Result<()> {
    let tmp = tempdir()?;
    let mut writer = ConversationStore::open(tmp.path())?;
    let mut capture = request();
    capture.inputs.insert(0, started());
    let mut tracker = ConversationTracker::default();
    let (mut updates, _) = tracker.apply(
        &ID.to_string(),
        &capture.inputs,
        |_, _| unreachable!(),
        |_| unreachable!(),
    )?;
    let entries = &mut updates[0].entries;
    entries[0].target_id = entries[1].target_id.clone();
    let tx = writer.store.db.transaction()?;
    assert!(rows::write_rows(&tx, &ID.to_string(), &updates[0]).is_err());
    tx.rollback()?;
    assert_eq!(count(&writer.store.db, "step"), 0);
    assert_eq!(count(&writer.store.db, "parsed_change"), 0);
    Ok(())
}

#[test]
fn ambiguous_candidates_are_immutable_and_versions_are_checked_on_retry() -> Result<()> {
    let tmp = tempdir()?;
    let path = tmp.path();
    let ambiguous = || CaptureIssue {
        kind: IssueKind::Ambiguous,
        stage: "correlation",
        detail: "multiple sessions",
        candidates: vec![ids::session(T, 1), ids::session(T, 2)],
        ts_us: T,
    };
    let mut writer = ConversationStore::open(path)?;
    assert_eq!(writer.record_issue(ID, 0, ambiguous(), None)?, 1);
    assert_eq!(writer.record_issue(ID, 0, ambiguous(), None)?, 1);
    let mut conflict = ambiguous();
    conflict.candidates.pop();
    assert!(writer.record_issue(ID, 0, conflict, None).is_err());
    drop(writer);
    let db = Connection::open(path.join("store.db"))?;
    for sql in [
        "UPDATE parsed_change SET parser_version=2",
        "UPDATE parsed_change SET parser_version=1, tracker_version=2",
        "UPDATE parsed_change SET tracker_version=1,
            inputs_json=json_set(inputs_json, '$[0].unexpected', 1)",
    ] {
        let mut writer = ConversationStore::open(path)?;
        db.execute_batch(sql)?;
        assert!(
            writer.record_issue(ID, 0, ambiguous(), None).is_err(),
            "{sql}"
        );
        drop(writer);
        assert!(ConversationStore::open(path).is_err(), "{sql}");
        db.execute(
            "UPDATE parsed_change SET parser_version=1, tracker_version=1",
            [],
        )?;
    }
    assert_eq!(count(&db, "capture_issue"), 1);
    assert_eq!(count(&db, "parsed_change"), 1);
    Ok(())
}
