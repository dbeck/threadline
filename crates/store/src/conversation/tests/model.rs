use super::*;

fn response() -> ParsedCapture {
    let mut capture = ParsedCapture::new(ID, 4);
    let ts_us = 1_200_000;
    let hash = capture.add_content("section", b"yes");
    capture.inputs.push(ParsedEvent::ResponseComplete {
        ts_us,
        sections: vec![Section {
            kind: "Prose".into(),
            content_hash: hash,
            bytes: 3,
            ..Default::default()
        }],
        finish_reason: Some("stop".into()),
        response_id: None,
        response_created: None,
        served_model: None,
        usage: None,
        provider_message: None,
        outcome: ResponseOutcome::Complete,
        res_bytes: 3,
        extra_hash: None,
    });
    capture
}

#[test]
fn repeated_content_keeps_the_first_kind_after_the_source_buffer_is_reused() -> Result<()> {
    let dir = tempdir()?;
    let mut store = ConversationStore::open(dir.path())?;
    let mut capture = ParsedCapture::new(ID, 0);
    let mut buffer = b"guide".to_vec();
    let hash = capture.add_content("text", buffer.as_slice());
    buffer.fill(0);
    assert_eq!(capture.add_content("section", String::from("guide")), hash);
    assert_eq!(capture.content.len(), 1);

    capture.inputs.push(started());
    capture.inputs.push(ParsedEvent::RequestComplete {
        ts_us: T,
        complete: true,
        body_bytes: 60,
        identity: None,
        request: Some(Box::new(Request {
            messages: vec![message("user", b"guide")],
            ..Default::default()
        })),
    });
    store.apply(capture, None)?;
    assert_eq!(store.store.get(&hash)?, b"guide");
    let kind: String =
        store
            .store
            .db
            .query_row("SELECT kind FROM blob WHERE hash=?1", [hash], |row| {
                row.get(0)
            })?;
    assert_eq!(kind, "text");
    Ok(())
}

fn write_conversation(store: &mut ConversationStore, retain: bool) -> Result<()> {
    let mut begin = ParsedCapture::new(ID, 0);
    begin.inputs.push(started());
    store.apply(begin, retain.then(start))?;
    if retain {
        store.apply(ParsedCapture::new(ID, 1), Some(chunk(1, 0, b"guide")))?;
        store.apply(ParsedCapture::new(ID, 2), Some(chunk(2, 5, b" more")))?;
    }
    let (seq, events) = store.apply(
        request(),
        retain.then(|| raw_event(3, raw::REQUEST_COMPLETE, json!({"bytes":10}))),
    )?;
    assert_eq!((seq, events.len()), (Some(2), 10));
    let answer = response();
    store.apply(answer, None)?;
    Ok(())
}

fn check_conversation(root: &Path) -> Result<()> {
    let report = crate::verify(root)?;
    assert!(report.problems.is_empty());
    let turn = "00000000-044c-702f-a1a9-5b801bd3dd06";
    let turns = crate::list_turns(root, None, None, None, 10)?;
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
    assert_eq!(inputs(&db, 3)?, response().inputs);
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
            let changes = (1..=3)
                .map(|n| inputs(&db, n))
                .collect::<Result<Vec<_>>>()?;
            for input in changes.iter().flatten() {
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
