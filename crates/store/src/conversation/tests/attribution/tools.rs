use super::*;

pub(super) fn invoke(capture: &mut ParsedCapture, id: &str, index: i64, content: &str) {
    let mut tool = call(index, id);
    tool.content_hash = capture.add_content("call", content);
    tool.bytes = content.len() as i64;
    capture.inputs.push(ParsedEvent::ToolCall {
        ts_us: T,
        call: tool,
    });
}

pub(super) fn result(capture: &mut ParsedCapture, id: &str, output: &str) {
    capture.add_content("tool_output", output.as_bytes());
    request_of(capture).messages.push(RequestMessage {
        tool_call_id: Some(id.into()),
        ..message("tool", output.as_bytes())
    });
}

#[test]
fn identical_parallel_calls_and_duplicate_delivery_keep_distinct_parents() -> Result<()> {
    both(|f| {
        let mut capture = exchange(1, "c", None, &[("user", "ask")]);
        invoke(&mut capture, "a", 0, "read\n{}");
        invoke(&mut capture, "a", 0, "read\n{}");
        invoke(&mut capture, "b", 1, "read\n{}");
        complete(&mut capture, vec![], Some("tool_calls"));
        assert_eq!(kinds(&f.write(capture)?), [StepCompleted; 4]);
        let mut next = exchange(2, "other", None, &[("user", "ask")]);
        result(&mut next, "b", "ok\r\n");
        result(&mut next, "a", "ok\n");
        answer(&mut next, "done");
        assert_eq!(
            kinds(&f.write(next)?),
            [StepCompleted, StepCompleted, StepCompleted, TurnCompleted]
        );
        assert_eq!(f.rows("SELECT c.provider_id,c.provider_index,r.content_hash FROM step r JOIN step c ON c.step_id=r.parent_id WHERE r.kind='ToolResult' ORDER BY r.seq")?,
            [format!("b|1|{}",blobs::hash(b"ok\r\n")),format!("a|0|{}",blobs::hash(b"ok\n"))]);
        assert_eq!(count(f.db(), "turn"), 1);
        Ok(())
    })
}

#[test]
fn replayed_call_matches_canonical_content_and_keeps_adjacent_prose() -> Result<()> {
    both(|f| {
        const CALL: &str = "read\n{\"a\":1,\"b\":2}";
        const CHANGED: &str = "read\n{\"a\":1,\"b\":3}";
        let mut capture = exchange(1, "a", Some("h"), &[("user", "ask")]);
        invoke(&mut capture, "a", 0, CALL);
        complete(&mut capture, vec![], None);
        assert_eq!(kinds(&f.write(capture)?), [StepCompleted; 3]);
        let mut next = exchange(
            2,
            "b",
            Some("h"),
            &[("user", "ask"), ("assistant", "nearby")],
        );
        let formatted = canonical::call("read", r#"{ "b": 2, "a": 1 }"#);
        assert_eq!(formatted, CALL);
        for (i, content) in [formatted.as_str(), CHANGED].iter().enumerate() {
            request_of(&mut next).messages[1].calls.push(Call {
                content_hash: blobs::hash(content.as_bytes()),
                bytes: content.len() as i64,
                ..call(i as i64, if i == 0 { "renamed" } else { "changed" })
            });
        }
        next.add_content("call", CHANGED.as_bytes());
        f.write(next)?;
        assert_eq!(
            f.rows("SELECT kind,provider_id FROM step ORDER BY seq")?,
            [
                "UserContext|",
                "UserMessage|",
                "ToolCall|a",
                "Prose|",
                "ToolCall|changed"
            ]
        );
        Ok(())
    })
}

#[test]
fn newest_result_selects_the_turn_and_resolves_the_only_unanswered_call() -> Result<()> {
    both(|f| {
        let first = |n, prompt, content| {
            let mut capture = exchange(n, "c", Some("h"), &[("user", prompt)]);
            invoke(&mut capture, "reuse", 0, content);
            complete(&mut capture, vec![], Some("tool_calls"));
            capture
        };
        let old = f.write(first(1, "one", "read\n{}"))?;
        let mut answered = exchange(2, "c", Some("h"), &[("user", "one")]);
        result(&mut answered, "reuse", "old");
        answer(&mut answered, "done");
        f.write(answered)?;
        let new = f.write(first(3, "two", "read\n[1]"))?;
        let mut latest = exchange(4, "other", Some("h"), &[]);
        result(&mut latest, "reuse", "new");
        answer(&mut latest, "second");
        let events = f.write(latest)?;
        assert_ne!(old[0].turn_id, new[0].turn_id);
        assert_eq!(events[0].turn_id, new[0].turn_id);
        assert_eq!(
            f.rows("SELECT parent_id FROM step WHERE kind='ToolResult' ORDER BY ts_us")?,
            [old[2].root_id(), new[2].root_id()]
        );
        Ok(())
    })
}

#[test]
fn carried_old_result_does_not_redirect_the_new_answer() -> Result<()> {
    both(|f| {
        let mut capture = exchange(1, "a", Some("h"), &[("user", "one")]);
        invoke(&mut capture, "first", 0, "read\n{}");
        complete(&mut capture, vec![], Some("tool_calls"));
        f.write(capture)?;
        let mut second = exchange(2, "b", Some("h"), &[("user", "two")]);
        invoke(&mut second, "second", 0, "read\n[2]");
        complete(&mut second, vec![], Some("tool_calls"));
        let active = f.write(second)?;
        let mut results = exchange(3, "c", Some("h"), &[]);
        result(&mut results, "first", "old");
        result(&mut results, "second", "new");
        answer(&mut results, "latest");
        let delivered = f.write(results)?;
        assert!(
            delivered
                .iter()
                .all(|e| e.turn_id == active.last().unwrap().turn_id)
        );
        assert_eq!(count(f.db(), "turn"), 2);
        Ok(())
    })
}

#[test]
fn conflicting_targets_are_not_guessed_or_shared_across_protocols() -> Result<()> {
    both(|f| {
        let mut capture = exchange(1, "c", Some("h"), &[("user", "same")]);
        invoke(&mut capture, "collision", 0, "read\n{}");
        invoke(&mut capture, "collision", 1, "read\n[1]");
        complete(&mut capture, vec![], Some("tool_calls"));
        f.write(capture)?;
        let mut next = exchange(2, "c", Some("h"), &[]);
        result(&mut next, "collision", "unresolved");
        f.write(next)?;
        assert_eq!(f.rows("SELECT kind FROM capture_issue")?, ["ambiguous"]);
        let mut third = exchange(3, "other", Some("h"), &[]);
        if let ParsedEvent::ExchangeStarted { protocol, .. } = &mut third.inputs[0] {
            *protocol = "anthropic".into();
        }
        result(&mut third, "collision", "other");
        f.write(third)?;
        assert_eq!(
            f.rows("SELECT parent_id FROM step WHERE kind='ToolResult'")?,
            ["", ""]
        );
        assert_eq!(count(f.db(), "capture_issue"), 1);
        Ok(())
    })
}

#[test]
fn pending_calls_flush_once_on_failure_and_explicit_sections_keep_their_order() -> Result<()> {
    both(|f| {
        let mut capture = exchange(1, "c", None, &[("user", "ask")]);
        invoke(&mut capture, "a", 0, "read\n{}");
        partial(&mut capture, "prefix");
        capture.inputs.push(ParsedEvent::ExchangeFinished {
            ts_us: T + 99_000,
            req_bytes: 1,
            res_bytes: 1,
            duration_ms: 1,
            sections: vec![],
        });
        let events = f.write(capture)?;
        assert_eq!(kinds(&events), [StepCompleted; 4]);
        let mut next = exchange(2, "other", None, &[]);
        result(&mut next, "a", "ok");
        invoke(&mut next, "b", 1, "read\n{}");
        next.add_content("section", b"after");
        let call = Section {
            provider_id: Some("b".into()),
            provider_index: Some(1),
            ..section("ToolCall", "read\n{}")
        };
        complete(
            &mut next,
            vec![call, section("Prose", "after")],
            Some("pause_turn"),
        );
        let events = f.write(next)?;
        assert_eq!(kinds(&events), [StepCompleted; 3]);
        assert_eq!(
            f.rows("SELECT kind FROM step ORDER BY seq")?,
            [
                "UserContext",
                "UserMessage",
                "Prose",
                "ToolCall",
                "ToolResult",
                "ToolCall",
                "Prose"
            ]
        );
        assert_eq!(f.rows("SELECT status FROM turn")?, ["active"]);
        Ok(())
    })
}

#[test]
fn provider_id_collision_between_clients_requires_a_session() -> Result<()> {
    both(|f| {
        let mut calls = Vec::new();
        for (n, client) in [(1, "left"), (2, "right")] {
            let mut capture = exchange(n, client, Some(client), &[("user", client)]);
            invoke(&mut capture, "id", 0, "read\n{}");
            complete(&mut capture, vec![], Some("tool_use"));
            let events = f.write(capture)?;
            assert_eq!(kinds(&events), [StepCompleted; 3]);
            calls.push(events[2].clone());
        }
        let mut right = exchange(3, "new", Some("right"), &[]);
        result(&mut right, "id", "ok");
        f.write(right)?;
        assert_eq!(
            f.rows("SELECT parent_id FROM step WHERE kind='ToolResult'")?,
            [calls[1].root_id()]
        );
        let mut unknown = exchange(4, "other", None, &[]);
        result(&mut unknown, "id", "ambiguous");
        f.write(unknown)?;
        assert_eq!(
            f.rows(
                "SELECT parent_id FROM step WHERE kind='ToolResult' ORDER BY ts_us DESC LIMIT 1"
            )?,
            [""]
        );
        assert_eq!(
            f.rows("SELECT candidates_json FROM capture_issue")?,
            [json!([calls[0].session_id, calls[1].session_id]).to_string()]
        );
        Ok(())
    })
}

#[test]
fn a_retry_after_an_earlier_tool_loop_answers_the_newest_turn() -> Result<()> {
    both(|f| {
        const CALL: &str = "read\n{}";
        let request = |n, later: &[(&str, &str)]| {
            let mut capture = exchange(n, "c", Some("h"), &[("user", "one")]);
            let content_hash = capture.add_content("call", CALL);
            let mut asked = message("assistant", CALL.as_bytes());
            asked.runs.clear();
            asked.calls.push(Call {
                content_hash,
                bytes: CALL.len() as i64,
                ..call(0, "a")
            });
            request_of(&mut capture).messages.push(asked);
            result(&mut capture, "a", "ok");
            for (role, text) in later {
                capture.add_content("text", text.as_bytes());
                request_of(&mut capture)
                    .messages
                    .push(message(role, text.as_bytes()));
            }
            capture
        };
        let mut first = exchange(1, "c", Some("h"), &[("user", "one")]);
        invoke(&mut first, "a", 0, CALL);
        complete(&mut first, vec![], Some("tool_calls"));
        f.write(first)?;
        let mut answered = request(2, &[]);
        answer(&mut answered, "answer");
        f.write(answered)?;
        let later = [("assistant", "answer"), ("user", "two")];
        let mut cut = request(3, &later);
        partial(&mut cut, "par");
        f.write(cut)?;
        let mut retry = request(4, &later);
        answer(&mut retry, "done");
        f.write(retry)?;
        assert_eq!(
            f.rows(
                "SELECT turn.seq, status, content_hash FROM step JOIN turn USING(turn_id)
                 WHERE step.kind='Prose' ORDER BY step.rowid"
            )?,
            [(0, "answer"), (1, "par"), (1, "done")]
                .map(|(turn, text)| format!("{turn}|completed|{}", blobs::hash(text.as_bytes())))
        );
        Ok(())
    })
}

#[test]
fn repeating_a_completed_tool_result_returns_to_the_turn_of_its_call() -> Result<()> {
    both(|f| {
        let mut first = exchange(1, "a", Some("h"), &[("user", "one")]);
        invoke(&mut first, "a", 0, "read\n{}");
        complete(&mut first, vec![], Some("tool_calls"));
        f.write(first)?;
        for (n, connection) in [(2, "a"), (3, "b")] {
            let mut answered = exchange(n, connection, Some("h"), &[]);
            result(&mut answered, "a", "ok");
            answer(&mut answered, "done");
            f.write(answered)?;
        }
        assert_eq!(f.rows("SELECT seq,status FROM turn")?, ["0|completed"]);
        assert_eq!(count(f.db(), "step WHERE kind='ToolResult'"), 1);
        Ok(())
    })
}
