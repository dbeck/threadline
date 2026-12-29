use std::process::Command;
use std::time::Duration;

use super::*;
use compaction::{ANSWER, carrying, compaction};
use tools::{invoke, result};

mod lifetime;

type Table = Vec<Vec<rusqlite::types::Value>>;

fn snapshot(db: &Connection) -> Result<Vec<Table>> {
    let mut tables = Vec::new();
    for table in ["session", "turn", "step", "section", "context_entry"] {
        let mut stmt = db.prepare(&format!("SELECT * FROM {table} ORDER BY 1"))?;
        let columns = stmt.column_count();
        let rows = stmt.query_map([], |row| {
            (0..columns)
                .map(|i| row.get(i))
                .collect::<rusqlite::Result<Vec<_>>>()
        })?;
        tables.push(rows.collect::<rusqlite::Result<Vec<_>>>()?);
    }
    Ok(tables)
}

fn checkpoint_position(db: &Connection) -> Result<i64> {
    Ok(
        db.query_row("SELECT last_change_seq FROM checkpoint", [], |row| {
            row.get(0)
        })?,
    )
}

fn call_request(n: u64, prompt: &str, content: &str) -> ParsedCapture {
    let mut capture = exchange(n, "a", Some("h"), &[("user", prompt)]);
    invoke(&mut capture, "reuse", 0, content);
    complete(&mut capture, vec![], Some("tool_calls"));
    capture
}

fn tool_result(n: u64, output: &str) -> ParsedCapture {
    let mut capture = exchange(n, "b", Some("h"), &[]);
    result(&mut capture, "reuse", output);
    answer(&mut capture, "done");
    capture
}

fn with_body_key(n: u64, header: Option<&str>, prompt: &str) -> ParsedCapture {
    let mut capture = exchange(n, &format!("c{n}"), header, &[("user", prompt)]);
    if let ParsedEvent::RequestComplete { identity, .. } = &mut capture.inputs[1] {
        *identity = HarnessIdentity::from_cache_key("body");
    }
    answer(&mut capture, "ok");
    capture
}

fn scenarios(name: &str) -> Vec<ParsedCapture> {
    match name {
        "tied" => lifetime::tied_exchanges(),
        "malformed" => lifetime::malformed_chat(),
        "side" => {
            let side = |n| {
                let mut request = exchange(n, "c", Some("h"), &[("user", "hint")]);
                if let ParsedEvent::ExchangeStarted { protocol, .. } = &mut request.inputs[0] {
                    *protocol = "anthropic".into();
                }
                request_of(&mut request).messages[0].side_turn = true;
                request
            };
            let mut first = side(1);
            partial(&mut first, "cut");
            let mut second = side(2);
            answer(&mut second, "hint");
            vec![first, second]
        }
        "history" => {
            let mut history = vec![("assistant", "earlier"); 174];
            history.push(("user", "start"));
            let mut first = exchange(1, "a", Some("h"), &history);
            answer(&mut first, "done");
            history.extend([("assistant", "done"), ("user", "next")]);
            let mut next = exchange(2, "b", Some("h"), &history);
            answer(&mut next, "ok");
            vec![first, next]
        }
        "pending" => {
            let mut first = call_request(1, "one", "read\n{}");
            first.inputs.pop();
            let mut other = exchange(2, "b", Some("independent"), &[("user", "another")]);
            other.add_content("section", b"prefix");
            other.inputs.push(ParsedEvent::ResponseBlock {
                ts_us: T + 1,
                ordinal: 0,
                name: None,
                block: section("Prose", "prefix"),
            });
            vec![first, other]
        }
        "tools" => vec![
            call_request(1, "one", "read\n{}"),
            tool_result(2, "old"),
            call_request(3, "two", "read\n[1]"),
            tool_result(4, "new"),
        ],
        "adoption" => {
            let mut opening = exchange(
                1,
                "a",
                Some("harness-1"),
                &[
                    ("user", "the older talk"),
                    ("assistant", "its answer"),
                    ("user", "start"),
                ],
            );
            answer(&mut opening, "the answer");
            let mut compact = compaction(2);
            answer(&mut compact, ANSWER);
            let mut carry = carrying(3);
            answer(&mut carry, "ok");
            let mut next = carrying(4);
            for (role, text) in [
                ("assistant", "ok"),
                ("assistant", "intervening"),
                ("user", "next"),
            ] {
                next.add_content("text", text.as_bytes());
                request_of(&mut next)
                    .messages
                    .push(message(role, text.as_bytes()));
            }
            answer(&mut next, "done");
            vec![
                opening,
                compact,
                carry,
                next,
                with_body_key(5, Some("fresh"), "new"),
            ]
        }
        "shift" => {
            let mut compact = compaction(1);
            answer(&mut compact, ANSWER);
            let mut later = exchange(2, "a", Some("harness-1"), &[("user", "start")]);
            answer(&mut later, "done");
            let mut carry = carrying(3);
            answer(&mut carry, "ok");
            vec![
                compact,
                later,
                carry,
                with_body_key(4, Some("fresh"), "new"),
            ]
        }
        "identity" => vec![
            with_body_key(1, None, "one"),
            with_body_key(2, None, "two"),
            with_body_key(3, Some("header"), "three"),
            with_body_key(4, Some("header"), "four"),
        ],
        "retry" => {
            let mut first = exchange(
                1,
                "a",
                Some("h"),
                &[("system", "first"), ("user", "repeat")],
            );
            partial(&mut first, "prefix");
            let mut retry = exchange(
                2,
                "b",
                Some("h"),
                &[("system", "changed"), ("user", "repeat")],
            );
            answer(&mut retry, "done");
            vec![first, retry]
        }
        "interleaved" => {
            let mut one = exchange(1, "shared", Some("one"), &[("user", "same")]);
            let mut two = exchange(2, "shared", Some("two"), &[("user", "same")]);
            two.inputs[0] = one.inputs[0].clone();
            if let ParsedEvent::ExchangeStarted { identity, .. } = &mut two.inputs[0] {
                identity.as_mut().unwrap().harness_id = "two".into();
            }
            complete(&mut one, vec![section("Prose", "answer")], Some("stop"));
            answer(&mut two, "answer");
            let mut finish = ParsedCapture::new(ID, 1);
            finish.inputs.push(one.inputs.pop().unwrap());
            finish.add_content("section", b"answer");
            let next = exchange(
                3,
                "shared",
                None,
                &[("user", "same"), ("assistant", "answer"), ("user", "next")],
            );
            vec![one, two, finish, next]
        }
        _ => panic!("unknown scenario"),
    }
}

fn write_prefix(root: &Path, name: &str, stop: usize, save_at: usize) -> Result<ConversationStore> {
    let mut writer = ConversationStore::open(root)?;
    for (index, capture) in scenarios(name).into_iter().take(stop).enumerate() {
        if index + 1 == save_at {
            writer.last_checkpoint -= checkpoint::INTERVAL;
        }
        writer.apply(capture, None)?;
    }
    assert_eq!(checkpoint_position(&writer.store.db)?, save_at as i64);
    Ok(writer)
}

// The worker stops after commit, holding the writer lock and its in-memory tail.
fn worker(root: &Path) -> Result<()> {
    let name = std::env::var("THREADLINE_SCENARIO")?;
    let stop = std::env::var("THREADLINE_STOP")?.parse()?;
    let save_at = std::env::var("THREADLINE_SAVE_AT")?.parse()?;
    let _writer = write_prefix(root, &name, stop, save_at)?;
    std::fs::write(root.join("committed"), [])?;
    loop {
        std::thread::park();
    }
}

fn kill_after_commit(root: &Path, name: &str, stop: usize, save_at: usize) -> Result<()> {
    let mut child = Command::new(std::env::current_exe()?)
        .args([
            "--exact",
            "conversation::tests::attribution::restart::hard_restart_matches_uninterrupted_writer",
        ])
        .env("THREADLINE_WORKER_ROOT", root)
        .env("THREADLINE_SCENARIO", name)
        .env("THREADLINE_STOP", stop.to_string())
        .env("THREADLINE_SAVE_AT", save_at.to_string())
        .stdout(std::process::Stdio::null())
        .spawn()?;
    let deadline = Instant::now() + Duration::from_secs(15);
    while !root.join("committed").exists() {
        if let Some(status) = child.try_wait()? {
            anyhow::bail!("worker exited before commit: {status}");
        }
        if Instant::now() >= deadline {
            child.kill()?;
            child.wait()?;
            anyhow::bail!("timed out waiting for commit");
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    child.kill()?;
    child.wait()?;
    Ok(())
}

#[test]
fn hard_restart_matches_uninterrupted_writer() -> Result<()> {
    if let Some(root) = std::env::var_os("THREADLINE_WORKER_ROOT") {
        return worker(Path::new(&root));
    }
    for (name, stop) in [
        ("side", 1),
        ("history", 1),
        ("identity", 1),
        ("identity", 3),
        ("tools", 1),
        ("tools", 3),
        ("retry", 1),
        ("interleaved", 3),
        ("adoption", 2),
        ("adoption", 3),
        ("shift", 3),
    ] {
        let baseline = tempdir()?;
        let mut control = write_prefix(baseline.path(), name, stop, 0)?;
        let before = snapshot(&control.store.db)?;
        let mut expected = Vec::new();
        for input in scenarios(name).into_iter().skip(stop) {
            expected.push(control.apply(input, None)?);
        }
        let after = snapshot(&control.store.db)?;
        for save_at in 0..=stop {
            let dir = tempdir()?;
            let root = dir.path();
            kill_after_commit(root, name, stop, save_at)?;
            let db = Connection::open(root.join("store.db"))?;
            let version = || db.query_row("PRAGMA data_version", [], |r| r.get::<_, i64>(0));
            let prior = version()?;
            let mut writer = ConversationStore::open(root)?;
            assert_eq!(version()?, prior, "{name} checkpoint {save_at}");
            assert_eq!(snapshot(&db)?, before);
            assert_eq!(count(&db, "capture_issue"), 0);
            for input in scenarios(name).into_iter().take(stop) {
                assert!(writer.apply(input, None)?.1.is_empty());
            }
            let mut actual = Vec::new();
            for input in scenarios(name).into_iter().skip(stop) {
                actual.push(writer.apply(input, None)?);
            }
            assert_eq!(actual, expected, "{name} checkpoint {save_at}");
            assert_eq!(snapshot(&db)?, after, "{name} checkpoint {save_at}");
            writer.close()?;
            assert_eq!(checkpoint_position(&db)?, scenarios(name).len() as i64);
            match name {
                "identity" => assert_eq!(count(&db, "session"), 2),
                "side" => assert_eq!(count(&db, "turn"), 1),
                "history" => {
                    assert_eq!(count(&db, "session"), 1);
                    assert_eq!(count(&db, "step"), 174 + 2 * 3);
                }
                _ => {}
            }
        }
    }
    Ok(())
}

#[test]
fn abandoned_calls_and_blocks_finish_once_without_closing_the_turn() -> Result<()> {
    let baseline = tempdir()?;
    let mut control = write_prefix(baseline.path(), "pending", 2, 0)?;
    for (id, ts_us) in [(ID, T), (OTHER, T + 1)] {
        let mut failure = ParsedCapture::new(id, 1);
        failure.inputs.push(ParsedEvent::UpstreamFailed {
            ts_us,
            sections: vec![],
            req_bytes: None,
            res_bytes: None,
            duration_ms: None,
            provider_status: None,
            proxy_status: None,
            cause: "upstream_body".into(),
        });
        control.apply(failure, None)?;
    }
    let partial_model = snapshot(&control.store.db)?;
    let expected = control.apply(tool_result(3, "ok"), None)?;
    for save_at in 0..=1 {
        let dir = tempdir()?;
        let root = dir.path();
        kill_after_commit(root, "pending", 2, save_at)?;
        let db = Connection::open(root.join("store.db"))?;
        let mut writer = ConversationStore::open(root)?;
        assert_eq!(snapshot(&db)?, partial_model);
        assert_eq!(count(&db, "parsed_change"), 4);
        assert_eq!(count(&db, "event"), 0);
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM capture_issue WHERE kind='interrupted' AND stage='recovery'
             AND ts_us IN (?1,?2)",
                [T, T + 1],
                |r| r.get::<_, i64>(0)
            )?,
            2
        );
        // Exercise replay of the recovery records themselves before a clean close.
        assert!(
            writer
                .apply(exchange(1, "duplicate", None, &[]), None)
                .is_err()
        );
        drop(writer);
        let mut writer = ConversationStore::open(root)?;
        assert_eq!(count(&db, "capture_issue"), 2);
        assert_eq!(snapshot(&db)?, partial_model);
        assert_eq!(writer.apply(tool_result(3, "ok"), None)?, expected);
        assert_eq!(snapshot(&db)?, snapshot(&control.store.db)?);
        writer.close()?;
        let mut writer = ConversationStore::open(root)?;
        assert!(writer.apply(tool_result(3, "ok"), None)?.1.is_empty());
        assert_eq!(count(&db, "capture_issue"), 2);
        assert_eq!(count(&db, "parsed_change"), 5);
    }
    Ok(())
}

#[test]
fn checkpoints_wait_for_open_blocks_even_on_shutdown() -> Result<()> {
    let dir = tempdir()?;
    let mut writer = write_prefix(dir.path(), "pending", 2, 0)?;
    let db = Connection::open(dir.path().join("store.db"))?;
    writer.last_checkpoint -= checkpoint::INTERVAL;
    writer.record_issue(ID, 2, issue(), None)?;
    assert_eq!(checkpoint_position(&db)?, 0);
    writer.close()?;
    assert_eq!(checkpoint_position(&db)?, 0);
    let mut writer = ConversationStore::open(dir.path())?;
    assert_eq!(writer.apply(tool_result(3, "ok"), None)?.1.len(), 3);
    writer.close()?;
    assert_eq!(checkpoint_position(&db)?, 6);
    Ok(())
}

#[test]
fn raw_retention_does_not_control_the_call_parent() -> Result<()> {
    for (retain, resume, remove) in [
        (false, false, false),
        (false, true, false),
        (true, true, false),
        (true, false, false),
        (true, false, true),
    ] {
        let dir = tempdir()?;
        let root = dir.path();
        let mut writer = ConversationStore::open(root)?;
        let (_, events) = writer.apply(call_request(1, "one", "read\n{}"), retain.then(start))?;
        let call_id = events.last().unwrap().root_id().to_owned();
        if retain {
            writer.apply(ParsedCapture::new(ID, 1), Some(chunk(1, 0, b"raw only")))?;
        }
        if remove {
            // Leave the call in the replay tail when its raw evidence is removed.
            assert!(
                writer
                    .apply(call_request(1, "conflict", "read"), None)
                    .is_err()
            );
            drop(writer);
        } else {
            writer.close()?;
        }
        let db = Connection::open(root.join("store.db"))?;
        if remove {
            assert_eq!(checkpoint_position(&db)?, 0);
            let hash = blobs::hash(b"raw only");
            db.execute("DELETE FROM event", [])?;
            db.execute("DELETE FROM blob WHERE hash=?1", [&hash])?;
            std::fs::remove_file(root.join("blobs").join(blobs::relative_path(&hash)?))?;
        }
        let mut writer = ConversationStore::open(root)?;
        let raw = resume.then(|| EventRecord {
            exchange_id: OTHER,
            ..start()
        });
        let (position, events) = writer.apply(tool_result(2, "done"), raw)?;
        assert_eq!(position, Some(2));
        assert_eq!(
            kinds(&events),
            [StepCompleted, StepCompleted, TurnCompleted]
        );
        let parent: String = db.query_row(
            "SELECT parent_id FROM step WHERE kind='ToolResult'",
            [],
            |r| r.get(0),
        )?;
        assert_eq!(parent, call_id);
        assert_eq!(count(&db, "turn"), 1);
        assert_eq!(count(&db, "capture_issue"), 0);
    }
    Ok(())
}

#[test]
fn failed_checkpoint_rolls_back_the_whole_change_and_poisons_the_writer() -> Result<()> {
    let dir = tempdir()?;
    let root = dir.path();
    let mut writer = ConversationStore::open(root)?;
    writer.last_checkpoint -= checkpoint::INTERVAL;
    writer.store.db.execute_batch(
        "CREATE TEMP TRIGGER fail BEFORE UPDATE ON checkpoint
         BEGIN SELECT RAISE(ABORT,'checkpoint failed'); END",
    )?;
    let send = |writer: &mut ConversationStore| {
        writer.apply(call_request(1, "one", "read\n{}"), Some(start()))
    };
    assert!(
        send(&mut writer)
            .unwrap_err()
            .to_string()
            .contains("checkpoint failed")
    );
    assert!(send(&mut writer).is_err());
    drop(writer);
    let db = Connection::open(root.join("store.db"))?;
    assert_eq!(checkpoint_position(&db)?, 0);
    for table in ["parsed_change", "step", "turn", "session", "blob", "event"] {
        assert_eq!(count(&db, table), 0, "{table}");
    }
    let mut writer = ConversationStore::open(root)?;
    assert_eq!(send(&mut writer)?.0, Some(1));
    writer.store.db.execute_batch(
        "CREATE TEMP TRIGGER fail BEFORE UPDATE ON checkpoint
         BEGIN SELECT RAISE(ABORT,'close failed'); END",
    )?;
    assert!(writer.close().is_err());
    assert_eq!(checkpoint_position(&db)?, 0);
    let writer = ConversationStore::open(root)?;
    assert_eq!(checkpoint_position(&db)?, 0);
    writer.close()?;
    assert_eq!(checkpoint_position(&db)?, 1);
    let mut writer = ConversationStore::open(root)?;
    assert_eq!(writer.apply(tool_result(2, "ok"), None)?.0, Some(2));
    assert_eq!(count(&db, "turn"), 1);
    Ok(())
}

#[test]
fn thread_anchors_preserve_all_eligible_requests_and_assistant_suffixes() -> Result<()> {
    let dir = tempdir()?;
    let root = dir.path();
    for n in 1..=3 {
        let mut writer = ConversationStore::open(root)?;
        let mut capture = exchange(n, "c", Some("h"), &[("user", "prompt")]);
        request_of(&mut capture).thread = Some(ThreadRef {
            kind: "thread".into(),
            object: json!({"id": n}),
            ..Default::default()
        });
        let suffix = capture.add_content("provider_message", b"assistant suffix");
        answer(&mut capture, "answer");
        let Some(ParsedEvent::ResponseComplete {
            provider_message,
            response_id,
            finish_reason,
            ..
        }) = capture.inputs.last_mut()
        else {
            unreachable!()
        };
        *provider_message = Some(suffix);
        *response_id = Some("shared".into());
        if n == 2 {
            *finish_reason = Some("refusal".into());
        }
        writer.apply(capture, None)?;
        writer.close()?;
    }
    let db = Connection::open(root.join("store.db"))?;
    let state: Vec<u8> = db.query_row("SELECT state FROM checkpoint", [], |r| r.get(0))?;
    let state: Value = serde_json::from_slice(&state)?;
    let tracker = &state["tracker"];
    let anchors = tracker["threads"]["shared"].as_array().unwrap();
    assert_eq!(anchors.len(), 2);
    for (anchor, n) in anchors.iter().zip([1, 3]) {
        assert_eq!(anchor["request"]["thread"]["object"]["id"], n);
        assert_eq!(anchor["provider_message"], blobs::hash(b"assistant suffix"));
    }
    for exchange in tracker["exchanges"].as_object().unwrap().values() {
        assert!(exchange["thread_request"].is_null());
    }
    Ok(())
}

#[test]
fn missing_checkpoint_content_or_tail_diagnostic_prevents_recovery() -> Result<()> {
    let dir = tempdir()?;
    write_prefix(dir.path(), "tools", 1, 1)?.close()?;
    let path = blobs::relative_path(&blobs::hash(b"one"))?;
    std::fs::remove_file(dir.path().join("blobs").join(path))?;
    assert!(ConversationStore::open(dir.path()).is_err());

    for sql in [
        "DELETE FROM capture_issue",
        "UPDATE capture_issue SET kind='unparsed'",
    ] {
        let dir = tempdir()?;
        kill_after_commit(dir.path(), "pending", 2, 1)?;
        let mut writer = ConversationStore::open(dir.path())?;
        assert!(
            writer
                .apply(exchange(1, "duplicate", None, &[]), None)
                .is_err()
        );
        drop(writer);
        let db = Connection::open(dir.path().join("store.db"))?;
        db.execute(sql, [])?;
        assert!(ConversationStore::open(dir.path()).is_err());
        assert_eq!(count(&db, "parsed_change"), 4);
    }
    Ok(())
}

#[test]
fn invalid_state_or_incomplete_tail_is_rejected_before_interruption_handling() -> Result<()> {
    for sql in [
        "UPDATE checkpoint SET state=x'00'",
        "UPDATE checkpoint SET state=CAST(json_set(state,'$.tracker.sessions_made',0) AS BLOB)",
        "UPDATE checkpoint SET state=CAST(json_set(state,'$.tracker_version',2) AS BLOB)",
        "UPDATE checkpoint SET last_change_seq=2",
        "UPDATE checkpoint SET last_change_seq=4",
        "DELETE FROM parsed_change WHERE change_seq=2",
        "DELETE FROM parsed_change WHERE change_seq=3",
        "UPDATE parsed_change SET inputs_json='[]' WHERE change_seq=2",
        "UPDATE parsed_change SET inputs_json='[' WHERE change_seq=3",
        "UPDATE parsed_change SET parser_version=2 WHERE change_seq=2",
        "UPDATE parsed_change SET tracker_version=2 WHERE change_seq=2",
        "UPDATE parsed_change SET source_key='bad' WHERE change_seq=2",
        "DELETE FROM blob",
    ] {
        let dir = tempdir()?;
        kill_after_commit(dir.path(), "tools", 3, 1)?;
        let db = Connection::open(dir.path().join("store.db"))?;
        let before = snapshot(&db)?;
        db.execute_batch(sql)?;
        assert!(ConversationStore::open(dir.path()).is_err(), "{sql}");
        assert_eq!(snapshot(&db)?, before);
        assert_eq!(count(&db, "capture_issue"), 0);
    }
    Ok(())
}
