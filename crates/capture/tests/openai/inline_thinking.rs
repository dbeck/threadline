use super::*;
use std::collections::BTreeSet;

fn user(text: &str) -> Value {
    json!({"role":"user","content":text})
}

fn assistant(text: &str) -> Value {
    json!({"role":"assistant","content":text})
}

fn body(messages: &[Value], with_cache_key: bool) -> Vec<u8> {
    let mut body = json!({"messages":messages});
    if with_cache_key {
        body["prompt_cache_key"] = json!("client");
    }
    body.to_string().into_bytes()
}

fn json_reply(text: &str) -> Vec<u8> {
    json!({"choices":[{"finish_reason":"stop","message":{"content":text}}]})
        .to_string()
        .into_bytes()
}

fn stream(deltas: &[Value], reason: Option<&str>) -> Vec<u8> {
    let mut body = String::new();
    for delta in deltas {
        body += &format!("data: {}\n\n", json!({"choices":[{"delta":delta}]}));
    }
    if let Some(reason) = reason {
        let end = json!({"choices":[{"delta":{},"finish_reason":reason}]});
        body += &format!("data: {end}\n\ndata: [DONE]\n\n");
    }
    body.into_bytes()
}

/// One delta for each character, so every tag and backtick run is cut.
fn characters(text: &str) -> Vec<Value> {
    text.chars()
        .map(|c| json!({"content":c.to_string()}))
        .collect()
}

/// Records a reply and the request that carries it. Returns every step with its
/// session and turn numbers, such as `1.0`, and its turn kind, direction, kind and
/// content. A restart must not change them.
fn replay(reply: &Reply, later: &[Value], with_cache_key: bool) -> Result<Vec<String>> {
    let run = |restart: bool| -> Result<Vec<String>> {
        let (dir, mut writer, db) = store()?;
        send(
            &mut writer,
            false,
            reply.events(A, &body(&[user("ask")], with_cache_key)),
        )?;
        if restart {
            drop(writer);
            writer = ConversationStore::open(dir.path())?;
        }
        let messages = [&[user("ask")], later].concat();
        let done = json_reply("done");
        send(
            &mut writer,
            false,
            Reply::json(&done).events(B, &body(&messages, with_cache_key)),
        )?;
        writer.close()?;
        assert_eq!(count(&db, "step WHERE bytes=0"), 0);
        assert_eq!(count(&db, "capture_issue"), 0);
        assert!(verify(dir.path())?.problems.is_empty());
        let steps = steps(&dir, &db)?;
        let turns: BTreeSet<&str> = steps.iter().map(|step| &step[..3]).collect();
        let sessions: BTreeSet<&str> = steps.iter().map(|step| &step[..1]).collect();
        assert_eq!(count(&db, "turn"), turns.len() as i64, "{steps:?}");
        assert_eq!(count(&db, "session"), sessions.len() as i64, "{steps:?}");
        Ok(steps)
    };
    let steps = run(false)?;
    assert_eq!(run(true)?, steps, "after a restart");
    Ok(steps)
}

fn steps(dir: &TempDir, db: &Connection) -> Result<Vec<String>> {
    let mut stmt = db.prepare(
        "SELECT z.rowid || '.' || t.seq || ' ' || t.kind || ' ' || s.direction || ' ' || s.kind,
                s.content_hash
         FROM step s JOIN session z USING(session_id) JOIN turn t USING(turn_id)
         WHERE s.kind != 'UserContext' ORDER BY s.rowid",
    )?;
    let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
    rows.map(|row| {
        let (step, hash): (String, String) = row?;
        Ok(format!("{step}: {}", blob(dir, db, &hash)))
    })
    .collect()
}

/// The steps of an unchanged reply. None of it is recorded again.
fn matched(reply: &[&str]) -> Vec<String> {
    let mut steps = vec!["1.0 work request UserMessage: ask".to_owned()];
    steps.extend(reply.iter().map(|step| format!("1.0 work response {step}")));
    steps.push("1.1 work request UserMessage: next".to_owned());
    steps.push("1.1 work response Prose: done".to_owned());
    steps
}

#[test]
fn an_unchanged_reply_matches_the_recorded_one() -> Result<()> {
    let cases: [(&str, &[&str]); 14] = [
        ("answer", &["Prose: answer"]),
        (
            "<think>plan</think>answer",
            &["InlineThinking: plan", "Prose: answer"],
        ),
        (
            "pre<think>plan</think>post",
            &["Prose: pre", "InlineThinking: plan", "Prose: post"],
        ),
        ("plan</think>answer", &["Prose: plan</think>answer"]),
        (
            "<think>plan</think>an</think>swer",
            &["InlineThinking: plan", "Prose: an</think>swer"],
        ),
        ("<think>plan", &["InlineThinking: plan"]),
        ("pre<think>plan", &["Prose: pre", "InlineThinking: plan"]),
        ("<think>plan</thi", &["InlineThinking: plan</thi"]),
        ("answer<thi", &["Prose: answer<thi"]),
        (
            "<think>plan<think>more</think>answer",
            &["InlineThinking: planmore", "Prose: answer"],
        ),
        (
            "Use `<think>x</think>` here",
            &["Prose: Use `<think>x</think>` here"],
        ),
        (
            "`a`<think>plan</think>``b",
            &["Prose: `a`", "InlineThinking: plan", "Prose: ``b"],
        ),
        ("a<think></think>b", &["Prose: ab"]),
        (
            " <think> </think>\n<think></think> <think>\n</think>answer",
            &["Prose: answer"],
        ),
    ];
    for (text, expected) in cases {
        let whole = json_reply(text);
        let pieces = stream(&characters(text), Some("stop"));
        for reply in [Reply::json(&whole), Reply::sse(&pieces)] {
            assert_eq!(
                replay(&reply, &[assistant(text), user("next")], false)?,
                matched(expected),
                "{text}, streaming {}",
                reply.streaming
            );
        }
    }
    Ok(())
}

#[test]
fn a_rewritten_reply_is_recorded_as_history() -> Result<()> {
    let tagged: &[&str] = &["InlineThinking: plan", "Prose: answer"];
    let literal: &[&str] = &["Prose: plan</think>answer"];
    for (text, recorded, returned) in [
        ("plan</think>answer", literal, "plananswer"),
        ("plan</think>answer", literal, "answer"),
        ("<think>plan</think>answer", tagged, "answer"),
    ] {
        let whole = json_reply(text);
        let pieces = stream(&characters(text), Some("stop"));
        for reply in [Reply::json(&whole), Reply::sse(&pieces)] {
            for with_cache_key in [false, true] {
                let mut expected = matched(recorded);
                expected.truncate(1 + recorded.len());
                if with_cache_key {
                    expected.extend([
                        format!("1.1 history request Prose: {returned}"),
                        "1.2 work request UserMessage: next".into(),
                        "1.2 work response Prose: done".into(),
                    ]);
                } else {
                    expected.extend([
                        "2.0 history request UserMessage: ask".into(),
                        format!("2.0 history request Prose: {returned}"),
                        "2.1 work request UserMessage: next".into(),
                        "2.1 work response Prose: done".into(),
                    ]);
                }
                let later = [assistant(returned), user("next")];
                assert_eq!(
                    replay(&reply, &later, with_cache_key)?,
                    expected,
                    "{text} returned as {returned}, streaming {}, cache key {with_cache_key}",
                    reply.streaming
                );
            }
        }
    }
    Ok(())
}

#[test]
fn text_before_a_call_matches_and_text_around_it_is_repeated() -> Result<()> {
    let call = json!({"index":0,"id":"c","type":"function",
        "function":{"name":"read","arguments":"{}"}});
    const CALL: &str = "response ToolCall: read\n{}";
    let cases: [(&[&str], &[&str]); 6] = [
        (&["<think>plan"], &["response InlineThinking: plan", CALL]),
        (
            &["plan</think>go"],
            &["response Prose: plan</think>go", CALL],
        ),
        (&["go<thi"], &["response Prose: go<thi", CALL]),
        (&["go`"], &["response Prose: go`", CALL]),
        (
            &["a", "b"],
            &[
                "response Prose: a",
                CALL,
                "response Prose: b",
                "request Prose: ab",
            ],
        ),
        (
            &["<think>a", "b</think>c"],
            &[
                "response InlineThinking: a",
                CALL,
                "response InlineThinking: b",
                "response Prose: c",
                "request InlineThinking: ab",
                "request Prose: c",
            ],
        ),
    ];
    for (texts, recorded) in cases {
        let mut deltas: Vec<Value> = texts.iter().map(|text| json!({"content":text})).collect();
        deltas.insert(1, json!({"tool_calls":[call]}));
        let reply = stream(&deltas, Some("tool_calls"));
        let later = [
            json!({"role":"assistant","content":texts.concat(),"tool_calls":[call]}),
            json!({"role":"tool","tool_call_id":"c","content":"ok"}),
        ];
        let mut expected = vec!["1.0 work request UserMessage: ask".to_owned()];
        expected.extend(recorded.iter().map(|step| format!("1.0 work {step}")));
        expected.push("1.0 work request ToolResult: ok".into());
        expected.push("1.0 work response Prose: done".into());
        assert_eq!(
            replay(&Reply::sse(&reply), &later, false)?,
            expected,
            "{texts:?}"
        );
    }
    Ok(())
}

#[test]
fn reasoning_before_text_matches_and_reasoning_between_text_does_not() -> Result<()> {
    let field = json!({"reasoning":"field"});
    let text = "<think>a</think>b";
    let reply = stream(&[field.clone(), json!({"content":text})], Some("stop"));
    assert_eq!(
        replay(&Reply::sse(&reply), &[assistant(text), user("next")], false)?,
        matched(&["Thinking: field", "InlineThinking: a", "Prose: b"])
    );

    let deltas = [json!({"content":"a<thi"}), field, json!({"content":"b"})];
    let reply = stream(&deltas, Some("stop"));
    let mut expected = matched(&["Prose: a<thi", "Thinking: field", "Prose: b"]);
    expected.truncate(4);
    expected.extend([
        "1.1 history request Prose: a<thib".into(),
        "1.2 work request UserMessage: next".into(),
        "1.2 work response Prose: done".into(),
    ]);
    let later = [assistant("a<thib"), user("next")];
    assert_eq!(replay(&Reply::sse(&reply), &later, true)?, expected);
    Ok(())
}

#[test]
fn unfinished_thinking_is_kept_whether_the_response_completes_or_not() -> Result<()> {
    let deltas = characters("pre<think>plan");
    for (reason, failed) in [(Some("stop"), false), (Some("length"), false), (None, true)] {
        let bytes = stream(&deltas, reason);
        let reply = Reply {
            failed,
            ..Reply::sse(&bytes)
        };
        let (dir, mut writer, db) = store()?;
        send(
            &mut writer,
            false,
            reply.events(A, &body(&[user("ask")], false)),
        )?;
        writer.close()?;
        assert_eq!(
            steps(&dir, &db)?,
            [
                "1.0 work request UserMessage: ask",
                "1.0 work response Prose: pre",
                "1.0 work response InlineThinking: plan",
            ]
        );
        let status: String = db.query_row("SELECT status FROM turn", [], |r| r.get(0))?;
        assert_eq!(status, if failed { "active" } else { "completed" });
        let events = recorded(&db, A);
        let outcome = events
            .iter()
            .find(|event| {
                matches!(
                    event,
                    ParsedEvent::ResponseComplete { .. } | ParsedEvent::UpstreamFailed { .. }
                )
            })
            .unwrap();
        assert_eq!(
            matches!(outcome, ParsedEvent::UpstreamFailed { .. }),
            failed
        );
        assert_eq!(count(&db, "capture_issue"), 0);
    }
    Ok(())
}

#[test]
fn a_reply_with_only_empty_thinking_reports_a_missing_generation() -> Result<()> {
    let text = "<think> </think>\n<think></think>";
    let whole = json_reply(text);
    let pieces = stream(&characters(text), Some("stop"));
    for reply in [Reply::json(&whole), Reply::sse(&pieces)] {
        let (dir, mut writer, db) = store()?;
        send(
            &mut writer,
            false,
            reply.events(A, &body(&[user("ask")], false)),
        )?;
        writer.close()?;
        assert_eq!(steps(&dir, &db)?, ["1.0 work request UserMessage: ask"]);
        let issue: String = db.query_row("SELECT detail FROM capture_issue", [], |r| r.get(0))?;
        assert_eq!(issue, "missing generation");
    }
    Ok(())
}
