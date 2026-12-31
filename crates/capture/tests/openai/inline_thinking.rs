use super::*;
use std::collections::BTreeSet;
use threadline_capture::InlineThinking::{self, Always, Auto, Never};
use threadline_transport::events::BodySummary;

const MODES: [InlineThinking; 3] = [Auto, Always, Never];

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

fn record(
    writer: &mut ConversationStore,
    mode: InlineThinking,
    events: Vec<TransportEvent>,
) -> Result<()> {
    let mut capture = ExchangeCapture::new(writer).with_inline_thinking(mode);
    for event in events {
        capture.apply(&event)?;
    }
    Ok(())
}

/// Records a reply and the request that carries it. Returns every step with its
/// session and turn numbers, such as `1.0`, and its turn kind, direction, kind and
/// content. A restart must not change them.
fn replay(
    mode: InlineThinking,
    reply: &Reply,
    later: &[Value],
    with_cache_key: bool,
) -> Result<Vec<String>> {
    let run = |restart: bool| -> Result<Vec<String>> {
        let (dir, mut writer, db) = store()?;
        let first = body(&[user("ask")], with_cache_key);
        record(&mut writer, mode, reply.events(A, &first))?;
        if restart {
            drop(writer);
            writer = ConversationStore::open(dir.path())?;
        }
        let next = body(&[&[user("ask")], later].concat(), with_cache_key);
        record(&mut writer, mode, done(&next))?;
        writer.close()?;
        checked_steps(&dir, &db)
    };
    let steps = run(false)?;
    assert_eq!(run(true)?, steps, "after a restart");
    Ok(steps)
}

/// The events of a request whose answer is `done` in every mode.
fn done(request: &[u8]) -> Vec<TransportEvent> {
    let reply = json!({"choices":[{"finish_reason":"stop","message":{"reasoning":"done"}}]});
    Reply::json(reply.to_string().as_bytes()).events(B, request)
}

fn checked_steps(dir: &TempDir, db: &Connection) -> Result<Vec<String>> {
    assert_eq!(count(db, "step WHERE bytes=0"), 0);
    assert_eq!(count(db, "capture_issue"), 0);
    assert!(verify(dir.path())?.problems.is_empty());
    let steps = steps(dir, db)?;
    let turns: BTreeSet<&str> = steps
        .iter()
        .filter_map(|step| step.split(' ').next())
        .collect();
    let sessions: BTreeSet<&str> = turns
        .iter()
        .filter_map(|turn| turn.split('.').next())
        .collect();
    assert_eq!(count(db, "turn"), turns.len() as i64, "{steps:?}");
    assert_eq!(count(db, "session"), sessions.len() as i64, "{steps:?}");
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
    steps.push("1.1 work response Thinking: done".to_owned());
    steps
}

/// The steps of a reply that comes back as `returned` and does not match.
fn unmatched(reply: &[&str], returned: &str, with_cache_key: bool) -> Vec<String> {
    let mut steps = matched(reply);
    steps.truncate(1 + reply.len());
    if with_cache_key {
        steps.extend([
            format!("1.1 history request {returned}"),
            "1.2 work request UserMessage: next".into(),
            "1.2 work response Thinking: done".into(),
        ]);
    } else {
        steps.extend([
            "2.0 history request UserMessage: ask".into(),
            format!("2.0 history request {returned}"),
            "2.1 work request UserMessage: next".into(),
            "2.1 work response Thinking: done".into(),
        ]);
    }
    steps
}

/// A text with its steps in `auto` and `always`. `never` stores the whole text.
const TEXTS: [(&str, &[&str], &[&str]); 14] = [
    ("answer", &["Prose: answer"], &["InlineThinking: answer"]),
    (
        "<think>plan</think>answer",
        &["InlineThinking: plan", "Prose: answer"],
        &["InlineThinking: plan", "Prose: answer"],
    ),
    (
        "pre<think>plan</think>post",
        &["Prose: pre", "InlineThinking: plan", "Prose: post"],
        &["InlineThinking: preplan", "Prose: post"],
    ),
    (
        "plan</think>answer",
        &["Prose: plan</think>answer"],
        &["InlineThinking: plan", "Prose: answer"],
    ),
    (
        "<think>plan</think>an</think>swer",
        &["InlineThinking: plan", "Prose: an</think>swer"],
        &["InlineThinking: plan", "Prose: an</think>swer"],
    ),
    (
        "<think>plan",
        &["InlineThinking: plan"],
        &["InlineThinking: plan"],
    ),
    (
        "pre<think>plan",
        &["Prose: pre", "InlineThinking: plan"],
        &["InlineThinking: preplan"],
    ),
    (
        "<think>plan</thi",
        &["InlineThinking: plan</thi"],
        &["InlineThinking: plan</thi"],
    ),
    (
        "answer<thi",
        &["Prose: answer<thi"],
        &["InlineThinking: answer<thi"],
    ),
    (
        "<think>plan<think>more</think>answer",
        &["InlineThinking: planmore", "Prose: answer"],
        &["InlineThinking: planmore", "Prose: answer"],
    ),
    (
        "Use `<think>x</think>` here",
        &["Prose: Use `<think>x</think>` here"],
        &["InlineThinking: Use `x", "Prose: ` here"],
    ),
    (
        "`a`<think>plan</think>``b",
        &["Prose: `a`", "InlineThinking: plan", "Prose: ``b"],
        &["InlineThinking: `a`plan", "Prose: ``b"],
    ),
    (
        "a<think></think>b",
        &["Prose: ab"],
        &["InlineThinking: a", "Prose: b"],
    ),
    (
        " <think> </think>\n<think></think> <think>\n</think>answer",
        &["Prose: answer"],
        &["Prose: answer"],
    ),
];

fn unchanged_replies_match(mode: InlineThinking) -> Result<()> {
    for (text, auto, always) in TEXTS {
        let literal = format!("Prose: {text}");
        let expected = match mode {
            Auto => auto,
            Always => always,
            Never => &[literal.as_str()],
        };
        let whole = json_reply(text);
        let pieces = stream(&characters(text), Some("stop"));
        for reply in [Reply::json(&whole), Reply::sse(&pieces)] {
            assert_eq!(
                replay(mode, &reply, &[assistant(text), user("next")], false)?,
                matched(expected),
                "{text}, streaming {}",
                reply.streaming
            );
        }
    }
    Ok(())
}

#[test]
fn an_unchanged_reply_matches_the_recorded_one() -> Result<()> {
    unchanged_replies_match(Auto)
}

#[test]
fn an_unchanged_reply_matches_in_always() -> Result<()> {
    unchanged_replies_match(Always)
}

#[test]
fn an_unchanged_reply_matches_in_never() -> Result<()> {
    unchanged_replies_match(Never)
}

fn rewritten_replies_become_history(mode: InlineThinking) -> Result<()> {
    let split: &[&str] = &["InlineThinking: plan", "Prose: answer"];
    let lone: &[&str] = &["Prose: plan</think>answer"];
    let pair: &[&str] = &["Prose: <think>plan</think>answer"];
    let lone = if mode == Always { split } else { lone };
    let pair = if mode == Never { pair } else { split };
    let kind = if mode == Always {
        "InlineThinking"
    } else {
        "Prose"
    };
    for (text, recorded, returned) in [
        ("plan</think>answer", lone, "plananswer"),
        ("plan</think>answer", lone, "answer"),
        ("<think>plan</think>answer", pair, "answer"),
    ] {
        let whole = json_reply(text);
        let pieces = stream(&characters(text), Some("stop"));
        for reply in [Reply::json(&whole), Reply::sse(&pieces)] {
            for with_cache_key in [false, true] {
                let later = [assistant(returned), user("next")];
                assert_eq!(
                    replay(mode, &reply, &later, with_cache_key)?,
                    unmatched(recorded, &format!("{kind}: {returned}"), with_cache_key),
                    "{text} returned as {returned}, streaming {}, cache key {with_cache_key}",
                    reply.streaming
                );
            }
        }
    }
    Ok(())
}

#[test]
fn a_rewritten_reply_is_recorded_as_history() -> Result<()> {
    rewritten_replies_become_history(Auto)
}

#[test]
fn a_rewritten_reply_is_recorded_as_history_in_always() -> Result<()> {
    rewritten_replies_become_history(Always)
}

#[test]
fn a_rewritten_reply_is_recorded_as_history_in_never() -> Result<()> {
    rewritten_replies_become_history(Never)
}

#[test]
fn text_before_a_call_matches_and_text_around_it_is_repeated() -> Result<()> {
    let call = json!({"index":0,"id":"c","type":"function",
        "function":{"name":"read","arguments":"{}"}});
    const CALL: &str = "response ToolCall: read\n{}";
    let cases: [(InlineThinking, &[&str], &[&str]); 11] = [
        (
            Auto,
            &["<think>plan"],
            &["response InlineThinking: plan", CALL],
        ),
        (
            Auto,
            &["plan</think>go"],
            &["response Prose: plan</think>go", CALL],
        ),
        (Auto, &["go<thi"], &["response Prose: go<thi", CALL]),
        (Auto, &["go`"], &["response Prose: go`", CALL]),
        (
            Auto,
            &["a", "b"],
            &[
                "response Prose: a",
                CALL,
                "response Prose: b",
                "request Prose: ab",
            ],
        ),
        (
            Auto,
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
        (
            Always,
            &["plan</think>go"],
            &["response InlineThinking: plan", "response Prose: go", CALL],
        ),
        (
            Always,
            &["plan</thi"],
            &["response InlineThinking: plan</thi", CALL],
        ),
        (
            Always,
            &["a", "b</think>c"],
            &[
                "response InlineThinking: a",
                CALL,
                "response InlineThinking: b",
                "response Prose: c",
                "request InlineThinking: ab",
                "request Prose: c",
            ],
        ),
        (
            Never,
            &["<think>plan</think>go"],
            &["response Prose: <think>plan</think>go", CALL],
        ),
        (
            Never,
            &["<think>a", "b</think>c"],
            &[
                "response Prose: <think>a",
                CALL,
                "response Prose: b</think>c",
                "request Prose: <think>ab</think>c",
            ],
        ),
    ];
    for (mode, texts, recorded) in cases {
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
        expected.push("1.0 work response Thinking: done".into());
        assert_eq!(
            replay(mode, &Reply::sse(&reply), &later, false)?,
            expected,
            "{mode:?} {texts:?}"
        );
    }
    Ok(())
}

#[test]
fn reasoning_before_text_matches_and_reasoning_between_text_does_not() -> Result<()> {
    let field = json!({"reasoning":"field"});
    let text = "<think>a</think>b";
    for mode in MODES {
        let split: &[&str] = &["Thinking: field", "InlineThinking: a", "Prose: b"];
        let literal: &[&str] = &["Thinking: field", "Prose: <think>a</think>b"];
        let reply = stream(&[field.clone(), json!({"content":text})], Some("stop"));
        let later = [assistant(text), user("next")];
        assert_eq!(
            replay(mode, &Reply::sse(&reply), &later, false)?,
            matched(if mode == Never { literal } else { split })
        );

        let kind = if mode == Always {
            "InlineThinking"
        } else {
            "Prose"
        };
        let deltas = [
            json!({"content":"a<thi"}),
            field.clone(),
            json!({"content":"b"}),
        ];
        let reply = stream(&deltas, Some("stop"));
        let recorded = [
            &format!("{kind}: a<thi"),
            "Thinking: field",
            &format!("{kind}: b"),
        ];
        let later = [assistant("a<thib"), user("next")];
        assert_eq!(
            replay(mode, &Reply::sse(&reply), &later, true)?,
            unmatched(&recorded, &format!("{kind}: a<thib"), true)
        );
    }
    Ok(())
}

#[test]
fn unfinished_thinking_is_kept_whether_the_response_completes_or_not() -> Result<()> {
    let deltas = characters("pre<think>plan");
    let split: &[&str] = &[
        "1.0 work request UserMessage: ask",
        "1.0 work response Prose: pre",
        "1.0 work response InlineThinking: plan",
    ];
    let thinking: &[&str] = &[split[0], "1.0 work response InlineThinking: preplan"];
    let literal: &[&str] = &[split[0], "1.0 work response Prose: pre<think>plan"];
    let endings = [(Some("stop"), false), (Some("length"), false), (None, true)];
    for (mode, expected, (reason, failed)) in endings.into_iter().flat_map(|ending| {
        [
            (Auto, split, ending),
            (Always, thinking, ending),
            (Never, literal, ending),
        ]
    }) {
        let bytes = stream(&deltas, reason);
        let reply = Reply {
            failed,
            ..Reply::sse(&bytes)
        };
        let (dir, mut writer, db) = store()?;
        let request = body(&[user("ask")], false);
        record(&mut writer, mode, reply.events(A, &request))?;
        writer.close()?;
        assert_eq!(steps(&dir, &db)?, expected);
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
    for (mode, reply) in [
        (Auto, Reply::json(&whole)),
        (Auto, Reply::sse(&pieces)),
        (Always, Reply::json(&whole)),
        (Always, Reply::sse(&pieces)),
    ] {
        let (dir, mut writer, db) = store()?;
        let request = body(&[user("ask")], false);
        record(&mut writer, mode, reply.events(A, &request))?;
        writer.close()?;
        assert_eq!(steps(&dir, &db)?, ["1.0 work request UserMessage: ask"]);
        let issue: String = db.query_row("SELECT detail FROM capture_issue", [], |r| r.get(0))?;
        assert_eq!(issue, "missing generation");
    }
    Ok(())
}

#[test]
fn a_response_that_starts_before_the_upload_ends_follows_the_mode() -> Result<()> {
    for (mode, expected) in [
        (Auto, "Prose: answer"),
        (Always, "InlineThinking: answer"),
        (Never, "Prose: answer"),
    ] {
        let (dir, mut writer, db) = store()?;
        let request = body(&[user("ask")], false);
        let reply = json_reply("answer");
        let summary = BodySummary {
            request_bytes: request.len() as u64,
            request_complete: true,
            response_bytes: reply.len() as u64,
        };
        let events = vec![
            start(A, "/custom", "identity"),
            headers(A, 1, 200, false, "identity"),
            response_chunk(A, 2, 0, &reply),
            chunk(A, 3, 0, &request),
            complete(A, 4, request.len()),
            terminal(A, 5, 200, summary, false),
        ];
        record(&mut writer, mode, events)?;
        writer.close()?;
        assert_eq!(
            steps(&dir, &db)?,
            [
                "1.0 work request UserMessage: ask".to_owned(),
                format!("1.0 work response {expected}"),
            ]
        );
    }
    Ok(())
}

#[test]
fn only_assistant_text_is_split() -> Result<()> {
    let text = "a</think>b <think>c</think>";
    let summary = format!("<conversation>\n{text}\n</conversation>\n<summary>\n{text}\n</summary>");
    let messages = [
        json!({"role":"system","content":text}),
        user(text),
        json!({"role":"assistant","content":null,"tool_calls":[
            {"id":"c","type":"function","function":{"name":"read","arguments":"{}"}}]}),
        json!({"role":"tool","tool_call_id":"c","content":text}),
        user(&summary),
    ];
    for mode in MODES {
        let (dir, mut writer, db) = store()?;
        record(&mut writer, mode, done(&body(&messages, false)))?;
        writer.close()?;
        let sent = request(&db, 2).messages;
        for (index, expected) in [(0, text), (1, text), (3, text), (4, summary.as_str())] {
            let [run] = sent[index].runs.as_slice() else {
                panic!("message {index} is split")
            };
            assert!(!run.inline);
            assert_eq!(blob(&dir, &db, &run.content_hash), expected);
        }
        assert!(sent[2].runs.is_empty());
    }
    Ok(())
}

#[test]
fn anthropic_text_is_the_same_in_every_mode() -> Result<()> {
    let text = "a<think>b</think>c</think>";
    let reply = json!({"type":"message","id":"msg_1","role":"assistant","model":"m",
        "content":[{"type":"text","text":text}],"stop_reason":"end_turn",
        "usage":{"input_tokens":1,"output_tokens":1}})
    .to_string();
    let reply = Reply {
        protocol: Protocol::Anthropic,
        ..Reply::json(reply.as_bytes())
    };
    for (mode, restart) in MODES
        .into_iter()
        .flat_map(|mode| [(mode, false), (mode, true)])
    {
        let (dir, mut writer, db) = store()?;
        let first = body(&[user("ask")], false);
        record(&mut writer, mode, reply.events(A, &first))?;
        if restart {
            drop(writer);
            writer = ConversationStore::open(dir.path())?;
        }
        let next = body(&[user("ask"), assistant(text), user("next")], false);
        record(&mut writer, mode, reply.events(B, &next))?;
        writer.close()?;
        assert_eq!(
            checked_steps(&dir, &db)?,
            [
                "1.0 work request UserMessage: ask",
                "1.0 work response Prose: a",
                "1.0 work response InlineThinking: b",
                "1.0 work response Prose: c</think>",
                "1.1 work request UserMessage: next",
                "1.1 work response Prose: a",
                "1.1 work response InlineThinking: b",
                "1.1 work response Prose: c</think>",
            ],
            "{mode:?}, restart {restart}"
        );
    }
    Ok(())
}

#[test]
fn a_reply_without_its_opening_tag_still_matches_in_always() -> Result<()> {
    let reply = json_reply("<think>plan</think>answer");
    let later = [assistant("plan</think>answer"), user("next")];
    assert_eq!(
        replay(Always, &Reply::json(&reply), &later, false)?,
        matched(&["InlineThinking: plan", "Prose: answer"])
    );
    Ok(())
}

#[test]
fn a_store_can_be_reopened_in_another_mode() -> Result<()> {
    for (first, second, text, recorded, returned) in [
        (
            Auto,
            Always,
            "answer",
            "Prose: answer",
            Some("InlineThinking: answer"),
        ),
        (
            Always,
            Auto,
            "answer",
            "InlineThinking: answer",
            Some("Prose: answer"),
        ),
        (Auto, Never, "answer", "Prose: answer", None),
        (
            Never,
            Auto,
            "<think>plan",
            "Prose: <think>plan",
            Some("InlineThinking: plan"),
        ),
    ] {
        for with_cache_key in [false, true] {
            let (dir, mut writer, db) = store()?;
            let reply = json_reply(text);
            let request = body(&[user("ask")], with_cache_key);
            record(&mut writer, first, Reply::json(&reply).events(A, &request))?;
            writer.close()?;
            let mut writer = ConversationStore::open(dir.path())?;
            let request = body(
                &[user("ask"), assistant(text), user("next")],
                with_cache_key,
            );
            record(&mut writer, second, done(&request))?;
            writer.close()?;
            let expected = match returned {
                Some(returned) => unmatched(&[recorded], returned, with_cache_key),
                None => matched(&[recorded]),
            };
            assert_eq!(
                checked_steps(&dir, &db)?,
                expected,
                "{first:?} {second:?} {text}"
            );
        }
    }
    Ok(())
}

#[test]
fn always_links_a_compaction_by_its_summary_or_session_identity() -> Result<()> {
    const SUMMARY: &str = "The user asked and got an answer.";
    let prompt = "<conversation>\n[User]: ask\n</conversation>\n\nSummarize it.";
    let carried = format!(
        "The conversation history before this point was compacted into the following summary:\n\n<summary>\n{SUMMARY}\n</summary>"
    );
    let tagged = format!("plan</think>{SUMMARY}");
    let summary = format!("CompactionSummary: {SUMMARY}");
    let thinking = format!("InlineThinking: {SUMMARY}");
    let untagged = [thinking.as_str()];
    let split = ["InlineThinking: plan", &summary];
    let linked = ["1.1", "1.2", "1.3"];
    let apart = ["2.0", "1.1", "1.2"];
    for (text, with_cache_key, recorded, [compaction, history, work]) in [
        (SUMMARY, false, &untagged[..], apart),
        (SUMMARY, true, &untagged, linked),
        (&tagged, false, &split, linked),
        (&tagged, true, &split, linked),
    ] {
        let mut expected = vec![
            "1.0 work request UserMessage: ask".to_owned(),
            "1.0 work response InlineThinking: answer".to_owned(),
            format!("{compaction} compaction request UserMessage: {prompt}"),
        ];
        expected.extend(
            recorded
                .iter()
                .map(|step| format!("{compaction} compaction response {step}")),
        );
        expected.extend([
            format!("{history} history request CompactionSummary: {carried}"),
            format!("{work} work request UserMessage: next"),
            format!("{work} work response Thinking: done"),
        ]);
        for restart in [false, true] {
            let (dir, mut writer, db) = store()?;
            for (id, message, key, reply) in [
                (A, "ask", true, "answer"),
                (
                    Uuid::from_u128(B.as_u128() + 1),
                    prompt,
                    with_cache_key,
                    text,
                ),
            ] {
                let reply = json_reply(reply);
                let request = body(&[user(message)], key);
                let events = Reply::json(&reply).events(id, &request);
                record(&mut writer, Always, events)?;
            }
            if restart {
                drop(writer);
                writer = ConversationStore::open(dir.path())?;
            }
            let request = body(&[user(&carried), user("next")], true);
            record(&mut writer, Always, done(&request))?;
            writer.close()?;
            assert_eq!(
                checked_steps(&dir, &db)?,
                expected,
                "{text}, cache key {with_cache_key}, restart {restart}"
            );
        }
    }
    Ok(())
}
