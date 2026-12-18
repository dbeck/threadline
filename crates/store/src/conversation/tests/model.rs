use super::*;

fn work() -> TurnRow {
    let session_id = ids::session(T, 1);
    TurnRow {
        turn_id: ids::turn(T, &session_id, 1),
        session_id,
        seq: 1,
        kind: "work".into(),
        status: "active".into(),
        started_ts_us: T,
        ..Default::default()
    }
}

pub(super) fn opening() -> Derived {
    let exchange = ID.to_string();
    let turn = work();
    let session = turn.session_id.clone();
    let history = ids::history(T, &session);
    let context = ids::context(T, &turn.turn_id);
    let mut model = Derived {
        session: Some(SessionRow {
            session_id: session.clone(),
            harness_id: Some("h".into()),
            started_ts_us: T,
            last_ts_us: T,
            ..Default::default()
        }),
        history_turn: Some(TurnRow {
            turn_id: history.clone(),
            session_id: session.clone(),
            seq: 0,
            kind: "history".into(),
            status: "active".into(),
            started_ts_us: T,
            ..Default::default()
        }),
        sections: vec![SectionRow {
            section_id: ids::system(T, &context, 0),
            step_id: context.clone(),
            position: 0,
            kind: "SystemPrompt".into(),
            content_hash: Some(blobs::hash(b"guide")),
            bytes: Some(5),
            parent_id: None,
        }],
        ..Default::default()
    };
    let base = StepRow {
        step_id: context.clone(),
        turn_id: Some(turn.turn_id.clone()),
        session_id: session.clone(),
        seq: Some(0),
        kind: "UserContext".into(),
        direction: "request".into(),
        ts_us: T,
        provenance: "observed".into(),
        ..Default::default()
    };
    model.steps.push(base);
    let mut call_ids = Vec::new();
    for (i, (position, kind, bytes, run)) in [
        (1, "UserMessage", "old", 1),
        (2, "Prose", "a", 2),
        (2, "InlineThinking", "b", 3),
        (2, "Prose", "c", 4),
        (2, "ToolCall", "read\n{}", 0),
        (2, "ToolCall", "read\n{}", 0),
        (3, "ToolResult", "ok\r\n", 5),
        (4, "ToolResult", "ok\n", 6),
        (5, "UserMessage", "now", 7),
    ]
    .into_iter()
    .enumerate()
    {
        let hash = blobs::hash(bytes.as_bytes());
        let mut step = StepRow {
            session_id: session.clone(),
            direction: "request".into(),
            ts_us: T,
            kind: kind.into(),
            position: Some(position),
            provenance: "observed".into(),
            content_hash: Some(hash.clone()),
            bytes: Some(bytes.len() as i64),
            ..Default::default()
        };
        if kind == "ToolCall" {
            let index = call_ids.len() as i64;
            step.step_id = ids::request_call(T, &exchange, position, index, &hash);
            step.provider_id = Some(if index == 0 { "a" } else { "b" }.into());
            step.provider_index = Some(index);
            call_ids.push(step.step_id.clone());
        } else {
            step.step_id = ids::request_run(T, &exchange, position, run, kind, &hash);
            if kind == "ToolResult" {
                step.parent_id = Some(call_ids[i - 6].clone());
            }
        }
        if position == 5 {
            step.seq = Some(1);
            step.turn_id = Some(turn.turn_id.clone());
        } else {
            step.seq = Some(i as i64);
            step.turn_id = Some(history.clone());
            model.entries.push(EntryRow {
                context_entry_id: ids::entry(T, &turn.turn_id, i, &hash),
                step_id: context.clone(),
                position: i as i64 + 1,
                kind: kind.into(),
                target_id: step.step_id.clone(),
                content_hash: hash,
                provenance: "recalled".into(),
            });
        }
        model.steps.push(step);
    }
    model.turn = Some(turn);
    model
}

fn response() -> (Batch<'static>, Derived) {
    let mut batch = Batch::new(ID, 4);
    let ts_us = 1_200_000;
    let mut turn = work();
    turn.status = "completed".into();
    turn.end_reason = Some("stop".into());
    turn.ended_ts_us = Some(ts_us);
    let hash = blobs::hash(b"yes");
    let step = StepRow {
        step_id: ids::response(ts_us, &ID.to_string(), 0, "Prose", &hash),
        turn_id: Some(turn.turn_id.clone()),
        session_id: turn.session_id.clone(),
        seq: Some(2),
        kind: "Prose".into(),
        direction: "response".into(),
        position: Some(0),
        provenance: "observed".into(),
        content_hash: Some(hash.clone()),
        bytes: Some(3),
        ts_us,
        finish_reason: turn.end_reason.clone(),
        ..Default::default()
    };
    batch.content.push(("section", b"yes"));
    batch.inputs.push(ParsedEvent::ResponseComplete {
        ts_us,
        sections: vec![Section {
            kind: "Prose".into(),
            content_hash: hash,
            bytes: 3,
            ..Default::default()
        }],
        finish_reason: turn.end_reason.clone(),
        response_id: None,
        response_created: None,
        served_model: None,
        usage: None,
        provider_message: None,
        outcome: ResponseOutcome::Complete,
        res_bytes: 3,
        extra_hash: None,
    });
    (
        batch,
        Derived {
            turn: Some(turn),
            steps: vec![step],
            ..Default::default()
        },
    )
}

fn write_conversation(store: &mut ConversationStore, retain: bool) -> Result<()> {
    let mut begin = Batch::new(ID, 0);
    begin.inputs.push(started());
    store.apply(begin, retain.then(start), |_| Ok(vec![]))?;
    if retain {
        store.apply(
            Batch::new(ID, 1),
            Some(chunk(1, 0, b"guide")),
            |_| unreachable!(),
        )?;
        store.apply(
            Batch::new(ID, 2),
            Some(chunk(2, 5, b" more")),
            |_| unreachable!(),
        )?;
    }
    let (seq, changes) = store.apply(
        request(),
        retain.then(|| raw_event(3, raw::REQUEST_COMPLETE, json!({"bytes":10}))),
        |_| Ok(vec![opening()]),
    )?;
    assert_eq!((seq, changes.len()), (Some(2), 1));
    let (answer, model) = response();
    store.apply(answer, None, |_| Ok(vec![model]))?;
    Ok(())
}

fn check_conversation(root: &Path) -> Result<()> {
    let report = crate::verify(root)?;
    assert!(report.problems.is_empty());
    let turn = "00000000-044c-702f-a1a9-5b801bd3dd06";
    let turns = crate::list_turns(root, None, None, 10)?;
    assert_eq!(turns.len(), 2);
    assert_eq!(turns[0].session_id, "00000000-044c-76a6-a952-5782e1efb6d9");
    let steps = crate::turn_steps_by_id(root, turn)?;
    assert_eq!(
        steps.steps[1].step_id,
        "00000000-044c-7cd9-9699-948334591c16"
    );
    assert_eq!(
        steps.steps[2].step_id,
        "00000000-04b0-71fc-a4a1-c7a6e8954209"
    );
    let reference = steps.steps[2].content_reference.as_ref().unwrap();
    assert_eq!(crate::turn_steps_from_step(root, reference)?, steps);
    assert_eq!(crate::read_step_content(root, reference)?, b"yes");
    let sections = crate::turn_sections_by_id(root, turn)?;
    assert_eq!(
        sections.context_step_id,
        "00000000-044c-7b8b-b416-eefdb1e46fc5"
    );
    assert_eq!(
        sections.sections[0].section_id,
        "00000000-044c-7653-96b2-5a51df5f7d2c"
    );
    assert_eq!(
        crate::read_section_content(
            root,
            sections.sections[0].content_reference.as_ref().unwrap()
        )?,
        b"guide"
    );
    let history = crate::turn_steps_by_id(root, "00000000-044c-78ab-9017-10c4cba19c1d")?;
    let context = crate::turn_context_by_id(root, turn)?;
    assert_eq!(context.entries.len(), 8);
    assert_eq!(
        context.entries[7].context_entry_id,
        "00000000-044c-7b70-828a-f5735bc4d989"
    );
    for (i, id) in [
        "00000000-044c-77a4-bfd0-c30201995ab8",
        "00000000-044c-7c9a-9ebd-67839a70a126",
        "00000000-044c-71fe-87d9-c5e79799b098",
        "00000000-044c-78a6-9879-9cdd7e571aea",
        "00000000-044c-75ae-9b8c-805900a95ba6",
        "00000000-044c-7e29-8f96-a897b826ccf3",
        "00000000-044c-7dc6-97ff-73e93915eaca",
        "00000000-044c-720e-a325-7afaa12907e7",
    ]
    .iter()
    .enumerate()
    {
        assert_eq!(history.steps[i].step_id, *id);
        assert_eq!(context.entries[i].target_step_id, *id);
    }
    for (i, bytes) in [(4, "read\n{}"), (5, "read\n{}"), (6, "ok\r\n"), (7, "ok\n")] {
        assert_eq!(
            crate::read_step_content(root, &context.entries[i].content_reference)?,
            bytes.as_bytes()
        );
    }
    let db = schema::open_read_only(&root.join("store.db"))?;
    assert_eq!(inputs(&db, 2)?, request().inputs);
    assert_eq!(inputs(&db, 3)?, response().0.inputs);
    let links: i64 = db.query_row(
        "SELECT count(*) FROM step r JOIN step c ON r.parent_id = c.step_id
         WHERE r.kind = 'ToolResult' AND c.kind = 'ToolCall'
         AND c.provider_index = r.seq - 6 AND r.exchange_id = ?1",
        [ID.to_string()],
        |r| r.get(0),
    )?;
    assert_eq!(links, 2);
    Ok(())
}

#[test]
fn parsed_evidence_stands_alone() -> Result<()> {
    for retain in [false, true] {
        let tmp = tempdir()?;
        let root = tmp.path();
        let mut store = ConversationStore::open(root)?;
        write_conversation(&mut store, retain)?;
        drop(store);
        check_conversation(root)?;
        if retain {
            assert_eq!(crate::raw_exchange_events(root, ID)?.len(), 4);
            let mut out = vec![];
            assert!(crate::write_raw_exchange_content(
                root,
                ID,
                raw::RawDirection::Request,
                false,
                &mut out
            )?);
            assert_eq!(out, b"guide more");
            let db = Connection::open(root.join("store.db"))?;
            let mut refs = BlobReferences::default();
            let batches = (1..=3)
                .map(|n| inputs(&db, n))
                .collect::<Result<Vec<_>>>()?;
            for input in batches.iter().flatten() {
                input.check(&mut refs)?;
            }
            let mut model = db.prepare(
                "SELECT content_hash FROM step WHERE content_hash IS NOT NULL
                 UNION SELECT content_hash FROM section WHERE content_hash IS NOT NULL
                 UNION SELECT content_hash FROM context_entry",
            )?;
            let hashes = model
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            for hash in &hashes {
                refs.add(hash, None)?;
            }
            let mut stmt = db.prepare(
                "SELECT DISTINCT json_extract(blobs,'$.chunk') FROM event
                 WHERE type='raw_request_chunk'",
            )?;
            let chunks = stmt
                .query_map([], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            db.execute("DELETE FROM event", [])?;
            for hash in chunks {
                if !refs.0.contains_key(hash.as_str()) {
                    db.execute("DELETE FROM blob WHERE hash=?1", [&hash])?;
                    std::fs::remove_file(root.join("blobs").join(blobs::relative_path(&hash)?))?;
                }
            }
        }
        assert!(crate::list_raw_exchanges(root, 10)?.is_empty());
        assert_eq!(crate::verify(root)?.checked, 11);
        check_conversation(root)?;
        let mut store = ConversationStore::open(root)?;
        assert_eq!(store.record_issue(OTHER, 0, issue(), None)?, 4);
    }
    Ok(())
}
