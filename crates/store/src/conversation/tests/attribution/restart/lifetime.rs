use super::*;

fn change(id: Uuid, sequence: u64, input: ParsedEvent) -> ParsedCapture {
    let mut capture = ParsedCapture::new(id, sequence);
    capture.inputs.push(input);
    capture
}

fn probe(path: &str, header: bool) -> ParsedEvent {
    ParsedEvent::ExchangeStarted {
        ts_us: 1_000_000,
        connection_id: None,
        method: "GET".into(),
        path: Some(path.into()),
        protocol: "openai".into(),
        identity: header.then(identity),
        user_agent: None,
        sdk_fingerprint: None,
        retry_count: None,
        anthropic_version: None,
        anthropic_beta: vec![],
    }
}

fn upload(key: Option<&str>, body_bytes: i64) -> ParsedEvent {
    ParsedEvent::RequestComplete {
        ts_us: T,
        complete: true,
        body_bytes,
        identity: key.and_then(HarnessIdentity::from_cache_key),
        request: None,
    }
}

fn terminal() -> ParsedEvent {
    ParsedEvent::ExchangeFinished {
        ts_us: T,
        req_bytes: 0,
        res_bytes: 0,
        duration_ms: 100,
        sections: vec![],
    }
}

#[test]
fn retries_after_release_use_only_the_stated_header() -> Result<()> {
    for (header, key) in [(true, None), (false, None), (false, Some("body"))] {
        let dir = tempdir()?;
        let mut writer = ConversationStore::open(dir.path())?;
        let facts = [probe("/v1/models", header), upload(key, 0), terminal()];
        let submit = |writer: &mut ConversationStore| -> Result<()> {
            for (seq, fact) in facts.iter().enumerate() {
                let result = writer.apply(change(ID, seq as u64, fact.clone()), None)?;
                assert_eq!(result, (Some(seq as i64 + 1), vec![]));
            }
            Ok(())
        };
        submit(&mut writer)?;
        for reopen in [false, true] {
            if reopen {
                writer.close()?;
                writer = ConversationStore::open(dir.path())?;
            }
            let retry = change(ID, 1, upload(key, 0));
            assert_eq!(writer.apply(retry, None)?, (Some(2), vec![]));
            assert!(!writer.tracker.has_exchange(&ID.to_string()));
            submit(&mut writer)?;
            assert!(!writer.tracker.has_exchange(&ID.to_string()));
            assert_eq!(count(&writer.store.db, "parsed_change"), 3);
            let expected = if header {
                Some(identity())
            } else {
                key.and_then(HarnessIdentity::from_cache_key)
            };
            let facts = inputs(&writer.store.db, 2)?;
            let ParsedEvent::RequestComplete { identity, .. } = &facts[0] else {
                panic!()
            };
            assert_eq!(*identity, expected);
        }
        let conflict = if header {
            upload(None, 1)
        } else {
            upload(Some("different"), 0)
        };
        let err = writer.apply(change(ID, 1, conflict), None).unwrap_err();
        assert!(err.to_string().contains("conflicting parsed evidence"));
        drop(writer);

        let mut writer = ConversationStore::open(dir.path())?;
        writer.record_issue(ID, 3, issue(), None)?;
        let err = writer.apply(change(ID, 4, terminal()), None).unwrap_err();
        assert_eq!(err.to_string(), "input after exchange completion");
        assert_eq!(count(&writer.store.db, "parsed_change"), 4);
        assert_eq!(count(&writer.store.db, "event"), 0);
    }
    Ok(())
}

#[test]
fn finished_probes_do_not_accumulate_in_live_or_saved_state() -> Result<()> {
    let dir = tempdir()?;
    let mut writer = ConversationStore::open(dir.path())?;
    writer.apply(call_request(1, "read", "read\n{}"), None)?;
    let mut sizes = Vec::new();
    for batch in 0..3 {
        for n in 0..20 {
            let path = if n % 2 == 0 { "/v1/models" } else { "/health" };
            let id = Uuid::from_u128(OTHER.as_u128() + batch * 20 + n);
            let mut capture = change(id, 0, probe(path, true));
            capture.inputs.extend([upload(None, 0), terminal()]);
            if n == 19 {
                writer.last_checkpoint -= checkpoint::INTERVAL;
            }
            writer.apply(capture, None)?;
        }
        let db = &writer.store.db;
        let (saved, position) = checkpoint::load(db)?;
        assert_eq!(position, writer.position);
        for tracker in [&writer.tracker, &saved] {
            let exchanges = &serde_json::to_value(tracker)?["exchanges"];
            assert_eq!(exchanges.as_object().unwrap().len(), 1);
            assert!(exchanges.get(ID.to_string()).is_some());
        }
        sizes.push(
            db.query_row("SELECT length(state) FROM checkpoint", [], |r| {
                r.get::<_, i64>(0)
            })?,
        );
        for path in ["/v1/models", "/health"] {
            let probes: i64 = db.query_row(
                "SELECT count(*) FROM parsed_change WHERE json_extract(inputs_json,'$[0].path')=?1",
                [path],
                |row| row.get(0),
            )?;
            assert_eq!(probes, 10 * (batch as i64 + 1));
        }
    }
    assert!(sizes.iter().max().unwrap() - sizes.iter().min().unwrap() < 100);
    writer.apply(tool_result(100, "done"), None)?;
    assert_eq!(
        count(
            &writer.store.db,
            "step WHERE kind='ToolResult' AND parent_id IS NOT NULL"
        ),
        1
    );
    Ok(())
}

pub(super) fn tied_exchanges() -> Vec<ParsedCapture> {
    let mut prefix = vec![
        call_request(1, "read", "read\n{}"),
        change(OTHER, 0, probe("/health", false)),
    ];
    for n in 3..=5 {
        let mut chat = exchange(n, "shared", Some(&format!("client{n}")), &[("user", "ask")]);
        answer(&mut chat, "ok");
        prefix.push(chat);
        if n == 3 {
            prefix.push(change(OTHER, 1, terminal()));
        }
    }
    let mut next = exchange(
        6,
        "shared",
        None,
        &[("user", "ask"), ("assistant", "ok"), ("user", "more")],
    );
    answer(&mut next, "done");
    prefix.extend([next, tool_result(7, "answer")]);
    for capture in &mut prefix {
        if let ParsedEvent::ExchangeStarted { ts_us, .. } = &mut capture.inputs[0] {
            *ts_us = 1_000_000;
        }
    }
    prefix
}

#[test]
fn tied_starts_preserve_writer_order_across_a_gap_and_replay() -> Result<()> {
    let baseline = tempdir()?;
    let mut control = write_prefix(baseline.path(), "tied", 6, 5)?;
    let dir = tempdir()?;
    kill_after_commit(dir.path(), "tied", 6, 5)?;
    let mut reopened = ConversationStore::open(dir.path())?;
    let (saved, position) = checkpoint::load(&reopened.store.db)?;
    assert_eq!(position, 5);
    let orders = |tracker: &ConversationTracker| -> Result<Vec<u64>> {
        let state = serde_json::to_value(tracker)?;
        let mut entries: Vec<_> = state["exchanges"].as_object().unwrap().iter().collect();
        entries.sort_by_key(|(id, _)| *id);
        Ok(entries
            .iter()
            .map(|(_, e)| e["start_order"].as_u64().unwrap())
            .collect())
    };
    assert_eq!(orders(&saved)?, [0, 2, 3]);
    for writer in [&mut control, &mut reopened] {
        assert_eq!(orders(&writer.tracker)?, [0, 2, 3, 4]);
        let state = serde_json::to_value(&writer.tracker)?;
        assert_eq!(state["calls"][0][1][0]["answered"], false);
        for capture in tied_exchanges().into_iter().skip(6) {
            writer.apply(capture, None)?;
        }
        assert_eq!(orders(&writer.tracker)?, [0, 2, 3, 4, 5, 6]);
        let state = serde_json::to_value(&writer.tracker)?;
        assert_eq!(state["calls"][0][1][0]["answered"], true);
        let exchanges = &state["exchanges"];
        let session =
            |n: u128| &exchanges[Uuid::from_u128(ID.as_u128() + n - 1).to_string()]["session_id"];
        assert_eq!(session(6), session(5));
        assert_eq!(session(7), session(1));
    }
    assert_eq!(snapshot(&control.store.db)?, snapshot(&reopened.store.db)?);
    Ok(())
}

pub(super) fn malformed_chat() -> Vec<ParsedCapture> {
    let mut request = change(ID, 0, started());
    request.inputs.push(upload(None, 5));
    request.issue(issue());
    let mut response = ParsedCapture::new(ID, 1);
    response.add_content("section", "verified");
    response.inputs.push(ParsedEvent::ResponseComplete {
        ts_us: T + 1,
        sections: vec![section("Prose", "verified")],
        finish_reason: Some("stop".into()),
        response_id: None,
        response_created: None,
        served_model: None,
        usage: None,
        provider_message: None,
        outcome: ResponseOutcome::Complete,
        res_bytes: 8,
        extra_hash: None,
    });
    vec![request, response, change(ID, 2, terminal())]
}

#[test]
fn sessionless_outcome_waits_for_a_terminal_until_replay_ends() -> Result<()> {
    for (stop, save_at) in [(2, 2), (2, 1), (3, 1), (3, 2)] {
        let dir = tempdir()?;
        kill_after_commit(dir.path(), "malformed", stop, save_at)?;
        let db = Connection::open(dir.path().join("store.db"))?;
        let outcome = inputs(&db, 2)?;
        assert!(matches!(
            outcome.as_slice(),
            [ParsedEvent::ResponseComplete {
                outcome: ResponseOutcome::Complete,
                ..
            }]
        ));
        for _ in 0..2 {
            let writer = ConversationStore::open(dir.path())?;
            assert!(!writer.tracker.has_exchange(&ID.to_string()));
            assert_eq!(writer.tracker.model_counts(), (0, 0, 0));
            assert_eq!(count(&db, "parsed_change"), stop as i64);
            assert_eq!(count(&db, "capture_issue"), 1);
            assert_eq!(
                count(
                    &db,
                    "capture_issue WHERE stage='request' AND kind='unparsed'"
                ),
                1
            );
            assert_eq!(inputs(&db, 2)?, outcome);
            writer.close()?;
            if stop == save_at {
                assert!(checkpoint::load(&db)?.0.has_exchange(&ID.to_string()));
            }
        }
        let mut writer = ConversationStore::open(dir.path())?;
        let result = writer.apply(change(ID, 2, terminal()), None);
        if stop == 2 {
            assert_eq!(
                result.unwrap_err().to_string(),
                "input after exchange completion"
            );
        } else {
            assert_eq!(result?, (Some(3), vec![]));
        }
    }
    Ok(())
}

#[test]
fn opens_initial_and_saved_checkpoints_with_retained_finished_probes() -> Result<()> {
    let dir = tempdir()?;
    ConversationStore::open(dir.path())?.close()?;
    let db = Connection::open(dir.path().join("store.db"))?;
    db.execute(
        "UPDATE checkpoint SET state=?1",
        [include_bytes!("initial.json").as_slice()],
    )?;
    let mut writer = ConversationStore::open(dir.path())?;
    let mut capture = change(ID, 0, probe("/v1/models", false));
    capture.inputs.push(terminal());
    writer.apply(capture, None)?;
    writer.close()?;
    db.execute(
        "UPDATE checkpoint SET state=?1",
        [include_bytes!("saved.json").as_slice()],
    )?;
    assert!(checkpoint::load(&db)?.0.has_exchange(&ID.to_string()));
    let writer = ConversationStore::open(dir.path())?;
    assert!(!writer.tracker.has_exchange(&ID.to_string()));
    assert_eq!(count(&db, "parsed_change"), 1);
    assert_eq!(count(&db, "capture_issue"), 0);
    Ok(())
}

#[test]
fn failure_and_recovery_release_probes_before_checkpointing() -> Result<()> {
    let dir = tempdir()?;
    let mut writer = ConversationStore::open(dir.path())?;
    for id in [ID, OTHER] {
        writer.apply(change(id, 0, probe("/health", false)), None)?;
    }
    let failed = ParsedEvent::UpstreamFailed {
        ts_us: T,
        req_bytes: Some(0),
        res_bytes: Some(0),
        duration_ms: Some(100),
        provider_status: None,
        proxy_status: Some(502),
        cause: "upstream_connect".into(),
        sections: vec![],
    };
    writer.apply(change(ID, 1, failed), None)?;
    assert!(!writer.tracker.has_exchange(&ID.to_string()));
    assert!(writer.tracker.has_exchange(&OTHER.to_string()));
    writer.close()?;
    for _ in 0..2 {
        let writer = ConversationStore::open(dir.path())?;
        for id in [ID, OTHER] {
            assert!(!writer.tracker.has_exchange(&id.to_string()));
        }
        assert_eq!(
            count(&writer.store.db, "capture_issue WHERE kind='interrupted'"),
            1
        );
        assert_eq!(writer.position, 4);
        writer.close()?;
        let db = Connection::open(dir.path().join("store.db"))?;
        let (saved, position) = checkpoint::load(&db)?;
        assert_eq!(position, 4);
        assert_eq!(serde_json::to_value(saved)?["exchanges"], json!({}));
    }
    Ok(())
}
