use super::*;
use ModelEventKind::*;

mod compaction;
mod restart;
mod tools;

struct Fixture {
    writer: ConversationStore,
    retain: bool,
}

impl Fixture {
    fn write(&mut self, capture: ParsedCapture<'_>) -> Result<Vec<ModelEvent>> {
        let raw = self.retain.then(|| EventRecord {
            exchange_id: capture.exchange_id,
            ..start()
        });
        let (_, events) = self.writer.apply(capture, raw)?;
        Ok(events)
    }

    fn db(&self) -> &Connection {
        &self.writer.store.db
    }

    fn rows(&self, sql: &str) -> Result<Vec<String>> {
        let mut statement = self.db().prepare(sql)?;
        let columns = statement.column_count();
        let mut result = Vec::new();
        let mut rows = statement.query([])?;
        while let Some(row) = rows.next()? {
            let mut fields = Vec::new();
            for index in 0..columns {
                use rusqlite::types::ValueRef::*;
                match row.get_ref(index)? {
                    Null => fields.push(String::new()),
                    Integer(value) => fields.push(value.to_string()),
                    Text(value) => fields.push(std::str::from_utf8(value)?.to_owned()),
                    _ => panic!("unexpected column in {sql}"),
                }
            }
            result.push(fields.join("|"));
        }
        Ok(result)
    }
}

fn both(test: impl Fn(&mut Fixture) -> Result<()>) -> Result<()> {
    for retain in [false, true] {
        let dir = tempdir()?;
        let writer = ConversationStore::open(dir.path())?;
        let mut f = Fixture { writer, retain };
        test(&mut f)?;
        assert_eq!(count(f.db(), "event") > 0, retain);
        assert!(crate::verify(dir.path())?.problems.is_empty());
    }
    Ok(())
}

fn exchange(
    n: u64,
    connection: &str,
    harness: Option<&str>,
    input_messages: &[(&str, &'static str)],
) -> ParsedCapture<'static> {
    let id = Uuid::from_u128(ID.as_u128() + n as u128 - 1);
    let mut capture = ParsedCapture::new(id, 0);
    let mut begin = started();
    if let ParsedEvent::ExchangeStarted {
        connection_id,
        retry_count,
        identity,
        ts_us,
        ..
    } = &mut begin
    {
        *connection_id = Some(connection.into());
        *retry_count = None;
        *identity = harness.map(|value| HarnessIdentity {
            harness_id: value.into(),
            source: "session_id".into(),
        });
        *ts_us = n as i64 * 1_000_000;
    }
    capture.inputs.push(begin);
    let mut messages = Vec::new();
    for (role, text) in input_messages {
        let bytes = text.as_bytes();
        capture.content.push(("text", bytes));
        messages.push(message(role, bytes));
    }
    capture.inputs.push(ParsedEvent::RequestComplete {
        ts_us: n as i64 * 1_000_000 + 100_000,
        complete: true,
        body_bytes: 100,
        identity: None,
        request: Some(Box::new(Request {
            messages,
            model: Some("m".into()),
            ..Default::default()
        })),
    });
    capture
}

fn request_of<'a>(capture: &'a mut ParsedCapture<'_>) -> &'a mut Request {
    let ParsedEvent::RequestComplete {
        request: Some(request),
        ..
    } = &mut capture.inputs[1]
    else {
        unreachable!()
    };
    request
}

fn section(kind: &str, text: &str) -> Section {
    Section {
        kind: kind.into(),
        content_hash: blobs::hash(text.as_bytes()),
        bytes: text.len() as i64,
        ..Default::default()
    }
}

fn complete(capture: &mut ParsedCapture<'_>, sections: Vec<Section>, reason: Option<&str>) {
    let ParsedEvent::RequestComplete { ts_us, .. } = capture.inputs[1] else {
        unreachable!()
    };
    capture.inputs.push(ParsedEvent::ResponseComplete {
        ts_us: ts_us + 50_000,
        sections,
        finish_reason: reason.map(String::from),
        response_id: None,
        response_created: None,
        served_model: None,
        usage: None,
        provider_message: None,
        outcome: ResponseOutcome::Complete,
        res_bytes: 10,
        extra_hash: None,
    });
}

fn answer(capture: &mut ParsedCapture<'static>, text: &'static str) {
    capture.content.push(("section", text.as_bytes()));
    complete(capture, vec![section("Prose", text)], Some("stop"));
}

fn partial(capture: &mut ParsedCapture<'static>, text: &'static str) {
    capture.content.push(("section", text.as_bytes()));
    capture.inputs.push(ParsedEvent::UpstreamFailed {
        ts_us: T + 50_000,
        sections: vec![section("Prose", text)],
        req_bytes: None,
        res_bytes: None,
        duration_ms: None,
        cause: "upstream_body".into(),
        provider_status: Some(200),
        proxy_status: None,
    });
}

fn kinds(events: &[ModelEvent]) -> Vec<ModelEventKind> {
    events.iter().map(|e| e.kind).collect()
}

#[test]
fn header_precedence_and_body_fallback_survive_retry() -> Result<()> {
    let headers = [
        ("session_id", "one"),
        ("X-Client-Request-Id", "two"),
        ("x-session-affinity", "three"),
        ("x-session-id", "four"),
    ];
    for i in 0..headers.len() {
        let value = HarnessIdentity::from_headers(headers[i..].iter().copied().rev()).unwrap();
        assert_eq!(
            (value.source, value.harness_id),
            (headers[i].0.to_lowercase(), headers[i].1.to_string())
        );
    }
    assert!(HarnessIdentity::from_headers([("session_id", ""), ("cookie", "other")]).is_none());
    both(|f| {
        let make_capture = |n, header| {
            let mut capture = exchange(n, "c1", header, &[("user", "repeat")]);
            if let ParsedEvent::RequestComplete { identity, .. } = &mut capture.inputs[1] {
                *identity = HarnessIdentity::from_cache_key("body");
            }
            capture
        };
        f.write(make_capture(1, Some("header")))?;
        assert!(f.write(make_capture(1, Some("header")))?.is_empty());
        f.write(make_capture(2, None))?;
        assert_eq!(
            f.rows(
                "SELECT harness_id, session_id = harness_id FROM session ORDER BY started_ts_us"
            )?,
            ["header|0", "body|0"]
        );
        assert_eq!(f.rows("SELECT json_extract(inputs_json,'$[1].identity.source'), json_extract(inputs_json,'$[1].identity.harness_id') FROM parsed_change ORDER BY change_seq")?, ["session_id|header","prompt_cache_key|body"]);
        Ok(())
    })
}

#[test]
fn retry_across_connections_preserves_context_and_repeated_prompt_opens_new_turn() -> Result<()> {
    both(|f| {
        let mut first = exchange(
            1,
            "a",
            Some("h"),
            &[("system", "first"), ("user", "repeat")],
        );
        partial(&mut first, "partial");
        let events = f.write(first)?;
        assert_eq!(kinds(&events), [StepCompleted; 3]);
        let turn = events[0].turn_id.clone();
        let mut second = exchange(
            2,
            "b",
            Some("h"),
            &[("system", "changed"), ("user", "repeat")],
        );
        answer(&mut second, "done");
        let events = f.write(second)?;
        assert_eq!(kinds(&events), [StepCompleted, TurnCompleted]);
        assert_eq!(events[0].turn_id, turn);
        assert_eq!(
            f.rows("SELECT content_hash FROM section")?,
            [blobs::hash(b"first")]
        );
        let events = f.write(exchange(
            3,
            "b",
            Some("h"),
            &[
                ("user", "repeat"),
                ("assistant", "done"),
                ("user", "repeat"),
            ],
        ))?;
        assert_ne!(events.last().unwrap().turn_id, turn);
        assert_eq!(
            f.rows("SELECT kind FROM step WHERE kind='UserMessage'")?,
            ["UserMessage"; 2]
        );
        Ok(())
    })
}

#[test]
fn rewritten_history_terminates_work_before_session_and_replacement() -> Result<()> {
    both(|f| {
        let old = f.write(exchange(
            1,
            "a",
            None,
            &[("user", "one"), ("assistant", "two")],
        ))?;
        let next = f.write(exchange(
            2,
            "a",
            None,
            &[("user", "one"), ("user", "different")],
        ))?;
        assert_eq!(
            kinds(&next),
            [
                TurnTerminated,
                SessionCompleted,
                StepCompleted,
                StepCompleted,
                StepCompleted
            ]
        );
        assert_eq!(old[0].session_id, next[1].session_id);
        assert_ne!(old[0].session_id, next[2].session_id);
        assert_eq!(
            f.rows("SELECT end_reason FROM turn WHERE status='terminated'")?,
            ["session_end"]
        );
        Ok(())
    })
}

#[test]
fn tied_histories_need_connection_evidence_and_record_ambiguity_once() -> Result<()> {
    both(|f| {
        let left = f.write(exchange(1, "a", Some("left"), &[("user", "same")]))?;
        let right = f.write(exchange(2, "b", Some("right"), &[("user", "same")]))?;
        let incoming = |n, c| exchange(n, c, None, &[("user", "same"), ("user", "next")]);
        let ambiguous = f.write(incoming(3, "other"))?;
        assert!(f.write(incoming(3, "other"))?.is_empty());
        assert_ne!(ambiguous[0].session_id, left[0].session_id);
        assert_ne!(ambiguous[0].session_id, right[0].session_id);
        assert_eq!(
            f.rows("SELECT candidates_json FROM capture_issue WHERE kind='ambiguous'")?,
            [json!([left[0].session_id, right[0].session_id]).to_string()]
        );
        let continued = f.write(incoming(4, "a"))?;
        assert_eq!(continued[0].session_id, left[0].session_id);
        assert_eq!(
            kinds(&continued),
            [TurnTerminated, StepCompleted, StepCompleted]
        );
        assert_eq!(
            f.rows("SELECT end_reason FROM turn WHERE status='terminated'")?,
            ["superseded"]
        );
        Ok(())
    })
}

#[test]
fn field_thinking_is_observable_but_only_inline_thinking_is_carried() -> Result<()> {
    both(|f| {
        let mut first = exchange(1, "a", None, &[("user", "one")]);
        first.content.extend([
            ("section", &b"hidden"[..]),
            ("section", b"inline"),
            ("section", b"answer"),
        ]);
        complete(
            &mut first,
            vec![
                section("Thinking", "hidden"),
                section("InlineThinking", "inline"),
                section("Prose", "answer"),
            ],
            None,
        );
        let events = f.write(first)?;
        assert_eq!(events.last().unwrap().kind, TurnCompleted);
        let mut second = exchange(
            2,
            "b",
            None,
            &[("user", "one"), ("assistant", "combined"), ("user", "next")],
        );
        request_of(&mut second).messages[1].runs = vec![
            Run {
                inline: true,
                ..run(b"inline")
            },
            run(b"answer"),
        ];
        let next = f.write(second)?;
        assert_eq!(next[0].session_id, events[0].session_id);
        assert_eq!(
            f.rows("SELECT kind FROM context_entry ORDER BY position")?,
            ["UserMessage", "InlineThinking", "Prose"]
        );
        assert_eq!(count(f.db(), "step"), 7);
        Ok(())
    })
}

#[test]
fn tied_start_times_follow_writer_order_and_an_earlier_state_stays_in_session() -> Result<()> {
    both(|f| {
        let first = f.write(exchange(1, "c", Some("first"), &[("user", "same")]))?;
        let mut other = exchange(2, "c", Some("other"), &[("user", "same")]);
        if let ParsedEvent::ExchangeStarted { ts_us, .. } = &mut other.inputs[0] {
            *ts_us = 1_000_000;
        }
        let second = f.write(other)?;
        assert_ne!(first[0].session_id, second[0].session_id);
        let continued = f.write(exchange(
            3,
            "c",
            None,
            &[("user", "same"), ("user", "next")],
        ))?;
        assert_eq!(continued[0].session_id, second[0].session_id);
        let earlier = f.write(exchange(4, "c", None, &[("user", "same")]))?;
        assert!(earlier.is_empty());
        assert_eq!(count(f.db(), "session"), 2);
        assert_eq!(count(f.db(), "turn"), 3);
        Ok(())
    })
}

#[test]
fn a_connection_cannot_assign_a_new_session_to_another_sessions_turn() -> Result<()> {
    both(|f| {
        let first = f.write(exchange(1, "shared", Some("one"), &[("user", "first")]))?;
        let next = f.write(exchange(
            2,
            "shared",
            Some("two"),
            &[("assistant", "unsolicited")],
        ))?;
        assert_ne!(first[0].session_id, next[0].session_id);
        assert_ne!(first[0].turn_id, next[0].turn_id);
        assert!(f.rows("SELECT step_id FROM step JOIN turn USING(turn_id) WHERE step.session_id != turn.session_id")?.is_empty());
        assert_eq!(count(f.db(), "turn"), 2);
        Ok(())
    })
}

#[test]
fn no_connection_id_cannot_break_a_tie() -> Result<()> {
    both(|f| {
        for (n, harness) in [(1, Some("one")), (2, Some("two")), (3, None)] {
            let mut capture = exchange(n, "", harness, &[("user", "same")]);
            if let ParsedEvent::ExchangeStarted { connection_id, .. } = &mut capture.inputs[0] {
                *connection_id = None;
            }
            if n == 3 {
                request_of(&mut capture)
                    .messages
                    .push(message("user", b"next"));
                capture.content.push(("text", b"next"));
            }
            f.write(capture)?;
        }
        assert_eq!(count(f.db(), "session"), 3);
        assert_eq!(count(f.db(), "capture_issue"), 1);
        Ok(())
    })
}

#[test]
fn branch_correction_precedes_steps_and_does_not_repeat_completion() -> Result<()> {
    both(|f| {
        let send = |n, conn, messages: &[(&str, &'static str)], reply| {
            let mut capture = exchange(n, conn, None, messages);
            if let ParsedEvent::ExchangeStarted { protocol, .. } = &mut capture.inputs[0] {
                *protocol = "anthropic".into();
            }
            answer(&mut capture, reply);
            capture
        };
        f.write(send(1, "a", &[("user", "work")], "summary"))?;
        let branch = f.write(send(
            2,
            "b",
            &[
                ("user", "work"),
                ("assistant", "summary"),
                ("user", "aside"),
            ],
            "hint",
        ))?;
        let main = f.write(send(
            3,
            "c",
            &[("user", "work"), ("assistant", "summary"), ("user", "next")],
            "done",
        ))?;
        assert_eq!(
            kinds(&main),
            [
                TurnUpdated,
                StepCompleted,
                StepCompleted,
                StepCompleted,
                TurnCompleted
            ]
        );
        assert_eq!(main[0].turn_id, branch[0].turn_id);
        assert_eq!(
            f.rows("SELECT kind FROM turn ORDER BY seq")?,
            ["work", "side", "work"]
        );
        Ok(())
    })
}

#[test]
fn applying_the_stored_inputs_in_memory_reconstructs_the_next_decision() -> Result<()> {
    both(|f| {
        let mut first = exchange(1, "c", Some("h"), &[("user", "start")]);
        answer(&mut first, "answer");
        let events = f.write(first)?;
        let mut replay = ConversationTracker::default();
        let (updates, _) = replay.apply(
            &ID.to_string(),
            &inputs(f.db(), 1)?,
            |_, _| unreachable!(),
            |_| unreachable!(),
        )?;
        assert_eq!(count(f.db(), "parsed_change"), 1);
        assert_eq!(updates[0].steps[0].step_id, events[0].root_id());
        let next = exchange(
            2,
            "new",
            Some("h"),
            &[("user", "start"), ("assistant", "answer"), ("user", "next")],
        );
        let (updates, _) = replay.apply(
            &OTHER.to_string(),
            &next.inputs,
            |_, _| unreachable!(),
            |_| unreachable!(),
        )?;
        let expected = f.write(next)?;
        let mut actual = vec![];
        for update in updates {
            update.events(&mut actual);
        }
        assert_eq!(actual, expected);
        assert_eq!(count(f.db(), "parsed_change"), 2);
        Ok(())
    })
}
