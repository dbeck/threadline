use super::*;
use rusqlite::types::Value as Cell;
use std::collections::BTreeMap;

type Table = Vec<Vec<Cell>>;

fn snapshot(db: &Connection) -> Result<Vec<Table>> {
    let mut tables = Vec::new();
    for table in ["session", "turn", "step", "section", "context_entry"] {
        let mut stmt = db.prepare(&format!("SELECT * FROM {table} ORDER BY rowid"))?;
        let columns = stmt.column_count();
        let rows = stmt.query_map([], |row| {
            (0..columns)
                .map(|i| row.get(i))
                .collect::<rusqlite::Result<Vec<_>>>()
        })?;
        tables.push(rows.collect::<rusqlite::Result<_>>()?);
    }
    Ok(tables)
}

// Assign a single ordinal per identity across all five tables, including
// forward references such as a context entry's target.
fn normalized(db: &Connection, time: i64) -> Result<Vec<Table>> {
    let mut ids = BTreeMap::new();
    let mut tables = snapshot(db)?;
    for cell in tables.iter_mut().flatten().flatten() {
        match cell {
            Cell::Text(text) if Uuid::parse_str(text).is_ok() => {
                let ordinal = ids.len();
                *text = ids
                    .entry(text.clone())
                    .or_insert_with(|| format!("id{ordinal}"))
                    .clone();
            }
            Cell::Integer(t) if *t == time => *t = TIME,
            _ => {}
        }
    }
    Ok(tables)
}

fn parsed_hashes(db: &Connection) -> Result<Vec<String>> {
    let mut stmt = db.prepare(
        "SELECT DISTINCT b.hash FROM parsed_change c, json_tree(c.inputs_json) j
        JOIN blob b ON b.hash=j.atom ORDER BY b.hash",
    )?;
    Ok(stmt
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

const FINAL: &[u8] = br#"{"id":"second","choices":[{"message":{"role":"assistant","content":"done"},"finish_reason":"stop"}],"usage":{"total_tokens":9}}"#;

#[test]
fn independent_captures_preserve_the_model_through_chunking_compression_and_retention() -> Result<()>
{
    let mut control = None;
    for (n, (coding, width, raw)) in [
        ("identity", usize::MAX, false),
        ("identity", 1, false),
        ("gzip", 9, true),
        ("deflate", 3, false),
        ("br", 7, true),
        ("zstd", 1, false),
        ("gzip, br", 5, false),
    ]
    .into_iter()
    .enumerate()
    {
        let (dir, mut writer, db) = store()?;
        let encode = |body: &[u8]| {
            coding
                .split(", ")
                .fold(body.to_vec(), |bytes, c| encoding::encode(c, &bytes))
        };
        let a = Uuid::from_u128(A.as_u128() + 2 * n as u128);
        let b = Uuid::from_u128(a.as_u128() + 1);
        let first = encode(PARALLEL.as_bytes());
        let last = encode(FINAL);
        let mut events = Reply {
            coding,
            width,
            ..Reply::sse(&first)
        }
        .events(a, PROMPT);
        events.extend(
            Reply {
                coding,
                width,
                ..Reply::json(&last)
            }
            .events(b, RESULTS),
        );
        let time = TIME + n as i64 * 100_000;
        for e in &mut events {
            e.observed_at = UNIX_EPOCH + Duration::from_micros(time as u64);
        }
        let all = events.len() as i64;
        send(&mut writer, raw, events)?;
        check_parents(&db)?;
        assert_eq!(count(&db, "event"), if raw { all } else { 0 });
        assert_eq!(count(&db, "capture_issue"), 0);
        for (id, size) in [(a, first.len()), (b, last.len())] {
            assert!(matches!(
                response(&recorded(&db, id)),
                ParsedEvent::ResponseComplete { outcome: ResponseOutcome::Complete, res_bytes, .. }
                    if *res_bytes == size as i64
            ));
        }
        let actual = (normalized(&db, time)?, parsed_hashes(&db)?);
        if let Some(expected) = &control {
            assert_eq!(&actual, expected, "{coding}");
        } else {
            control = Some(actual);
        }
        writer.close()?;
        assert!(verify(dir.path())?.problems.is_empty());
    }
    Ok(())
}

fn first_exchange() -> Vec<TransportEvent> {
    let width = PARALLEL.find("data: {\"choices\":[],").unwrap();
    Reply {
        width,
        ..Reply::sse(PARALLEL.as_bytes())
    }
    .events(A, PROMPT)
}

#[test]
fn checkpoint_and_replay_produce_exact_rows_and_the_same_next_notifications() -> Result<()> {
    let (dir, mut writer, db) = store()?;
    let mut prefix = first_exchange();
    prefix.truncate(5);
    send(&mut writer, false, prefix)?;
    writer.close()?;
    let stale: (i64, Vec<u8>) =
        db.query_row("SELECT last_change_seq,state FROM checkpoint", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })?;
    assert!(matches!(
        inputs(&db, stale.0).as_slice(),
        [ParsedEvent::ToolCall { .. }, ParsedEvent::ToolCall { .. }]
    ));
    drop(dir);

    let mut control = None;
    for mode in ["uninterrupted", "current", "stale", "initial"] {
        let (dir, mut writer, db) = store()?;
        let initial: Vec<u8> = db.query_row("SELECT state FROM checkpoint", [], |r| r.get(0))?;
        let first = send(&mut writer, false, first_exchange())?;
        let before = snapshot(&db)?;
        if mode != "uninterrupted" {
            writer.close()?;
            if mode == "initial" {
                db.execute(
                    "UPDATE checkpoint SET last_change_seq=0,state=?1",
                    [initial],
                )?;
            } else if mode == "stale" {
                db.execute(
                    "UPDATE checkpoint SET last_change_seq=?1,state=?2",
                    rusqlite::params![stale.0, stale.1],
                )?;
            }
            writer = ConversationStore::open(dir.path())?;
            assert_eq!(before, snapshot(&db)?);
            assert!(send(&mut writer, false, first_exchange())?.is_empty());
            assert_eq!(count(&db, "capture_issue"), 0);
        }
        let second = send(&mut writer, false, Reply::json(FINAL).events(B, RESULTS))?;
        check_parents(&db)?;
        assert!(!second.is_empty());
        let actual = (before, first, snapshot(&db)?, second);
        if let Some(expected) = &control {
            assert_eq!(&actual, expected, "{mode}");
        } else {
            control = Some(actual);
        }
        writer.close()?;
    }
    Ok(())
}

#[test]
fn restart_after_committed_calls_preserves_parents_and_reports_interruption_once() -> Result<()> {
    let (dir, mut writer, db) = store()?;
    let mut prefix = first_exchange();
    prefix.truncate(5);
    send(&mut writer, false, prefix)?;
    writer.close()?;
    ConversationStore::open(dir.path())?.close()?;
    let before = snapshot(&db)?;
    let mut writer = ConversationStore::open(dir.path())?;
    assert_eq!(snapshot(&db)?, before);
    assert_eq!(count(&db, "capture_issue"), 1);
    assert_eq!(
        db.query_row("SELECT kind FROM capture_issue", [], |r| r
            .get::<_, String>(0))?,
        "interrupted"
    );
    send(&mut writer, false, Reply::json(FINAL).events(B, RESULTS))?;
    check_parents(&db)?;
    writer.close()
}

#[test]
fn either_write_failure_rolls_back_calls_sections_and_raw_bytes() -> Result<()> {
    for table in ["event", "parsed_change"] {
        let (_dir, mut writer, db) = store()?;
        let mut capture = OpenAiCapture::new(&mut writer).with_raw();
        let events = Reply::sse(PARALLEL.as_bytes()).events(A, PROMPT);
        for e in &events[..4] {
            capture.apply(e)?;
        }
        let before = snapshot(&db)?;
        let blobs = count(&db, "blob");
        db.execute_batch(&format!(
            "CREATE TRIGGER fail BEFORE INSERT ON {table}
            BEGIN SELECT RAISE(ABORT,'blocked response'); END;"
        ))?;
        let err = capture.apply(&events[4]).unwrap_err();
        assert!(err.to_string().contains("blocked response"));
        assert!(capture.apply(&events[5]).is_err());
        assert_eq!(count(&db, "event"), 4);
        assert_eq!(count(&db, "parsed_change"), 3);
        assert_eq!(count(&db, "blob"), blobs);
        assert_eq!(snapshot(&db)?, before);
    }
    Ok(())
}

fn with_shared_chunk() -> Vec<TransportEvent> {
    let mut events = Reply::json(FINAL).events(B, RESULTS);
    let mut end = events.pop().unwrap();
    events.pop();
    let start = FINAL.windows(4).position(|v| v == b"done").unwrap();
    let (head, rest) = FINAL.split_at(start);
    for (offset, bytes) in [(0, head), (start, &rest[..4]), (start + 4, &rest[4..])] {
        events.push(response_chunk(B, events.len() as u64, offset, bytes));
    }
    end.sequence = events.len() as u64;
    events.push(end);
    events
}

fn stripped_copy(dir: &TempDir, db: &Connection) -> Result<TempDir> {
    let copy = tempdir()?;
    let target = copy.path().join("store.db");
    db.execute("VACUUM INTO ?1", [target.to_str().unwrap()])?;
    let stripped = Connection::open(target)?;
    let hashes = parsed_hashes(&stripped)?;
    let mut stmt = db.prepare("SELECT hash,path FROM blob")?;
    let mut removed = 0;
    let mut shared = 0;
    for blob in stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
        let (hash, path) = blob?;
        let raw: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM event WHERE json_extract(blobs,'$.chunk')=?1)",
            [&hash],
            |r| r.get(0),
        )?;
        if raw && !hashes.contains(&hash) {
            stripped.execute("DELETE FROM blob WHERE hash=?1", [&hash])?;
            removed += 1;
        } else {
            if raw {
                shared += 1;
                assert_eq!(fs::read(dir.path().join("blobs").join(&path))?, b"done");
            }
            let out = copy.path().join("blobs").join(&path);
            fs::create_dir_all(out.parent().unwrap())?;
            fs::copy(dir.path().join("blobs").join(path), out)?;
        }
    }
    assert_eq!(shared, 1);
    assert!(removed > 0);
    stripped.execute("DELETE FROM event", [])?;
    assert_eq!(count(&stripped, "event"), 0);
    assert_eq!(parsed_hashes(&stripped)?, hashes);
    Ok(copy)
}

#[test]
fn raw_retention_can_change_across_restarts_and_raw_only_content_can_be_removed() -> Result<()> {
    let mut control = None;
    for retain in [false, true] {
        let (dir, mut writer, db) = store()?;
        send(&mut writer, false, first_exchange())?;
        writer.close()?;
        let mut writer = ConversationStore::open(dir.path())?;
        send(&mut writer, retain, with_shared_chunk())?;
        writer.close()?;
        check_parents(&db)?;
        let mut roots = Vec::new();
        if retain {
            let mut bytes = Vec::new();
            assert!(threadline_store::write_raw_exchange_content(
                dir.path(),
                B,
                threadline_store::RawDirection::Response,
                false,
                &mut bytes
            )?);
            assert_eq!(bytes, FINAL);
            roots.push(stripped_copy(&dir, &db)?);
        }
        roots.push(dir);
        for root in roots {
            let db = Connection::open(root.path().join("store.db"))?;
            let raw = count(&db, "event");
            let mut writer = ConversationStore::open(root.path())?;
            let next = std::str::from_utf8(RESULTS)?
                .trim_end()
                .strip_suffix("]}")
                .unwrap()
                .to_string()
                + r#",{"role":"assistant","content":"done"},{"role":"user","content":"again"}]}"#;
            let id = Uuid::from_u128(B.as_u128() + 1);
            let effects = send(
                &mut writer,
                false,
                Reply::json(FINAL).events(id, next.as_bytes()),
            )?;
            assert_eq!(count(&db, "event"), raw);
            assert_eq!(count(&db, "session"), 1);
            assert_eq!(count(&db, "turn"), 2);
            assert_eq!(count(&db, "capture_issue"), 0);
            let actual = (snapshot(&db)?, effects);
            if let Some(expected) = &control {
                assert_eq!(&actual, expected);
            } else {
                control = Some(actual);
            }
            writer.close()?;
            assert!(verify(root.path())?.problems.is_empty());
        }
    }
    Ok(())
}
