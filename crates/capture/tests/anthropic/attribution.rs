use super::conversation::snapshot;
use super::threads::{Recorder, assistant_text, opened, reply, result};
use super::*;
use threadline_store::conversation::ModelEventKind;

const SUGGESTION: &str = "[SUGGESTION MODE: suggest the next action]";
const RECAP: &str = "The user stepped away and is coming back. Recap.";
const COMPACT: &str = "CRITICAL: Respond with TEXT ONLY.\n\nYour task is to create a detailed \
    summary of the conversation so far.\n\n<example>\n<summary>\n1. Primary request\n</summary>\n\
    </example>\n\nREMINDER: respond with an <analysis> block followed by a <summary> block.";

/// A request with its reply, or a rate limit when there is none, and the
/// turns that the store then holds.
struct Exchange {
    messages: Vec<Value>,
    reply: Option<(Value, &'static str)>,
    turns: &'static str,
}

fn answered(messages: Vec<Value>, text: &str, turns: &'static str) -> Exchange {
    Exchange {
        messages,
        reply: Some((assistant_text(text), "end_turn")),
        turns,
    }
}

fn limited(messages: Vec<Value>, turns: &'static str) -> Exchange {
    Exchange {
        messages,
        reply: None,
        turns,
    }
}

fn calling(messages: Vec<Value>, content: Value, turns: &'static str) -> Exchange {
    Exchange {
        messages,
        reply: Some((content, "tool_use")),
        turns,
    }
}

fn prompt(text: &str) -> Value {
    user(json!(text))
}

fn said(text: &str) -> Value {
    assistant(assistant_text(text))
}

fn bash(id: &str) -> Value {
    json!([{"type":"tool_use","id":id,"name":"bash","input":{"command":"true"}}])
}

fn read(id: &str) -> Value {
    json!([
        {"type":"thinking","thinking":"plan","signature":"sig"},
        {"type":"text","text":"Hello"},
        {"type":"tool_use","id":id,"name":"read","input":{"path":"a.txt"}}
    ])
}

fn followed(messages: &[Value], more: &[Value]) -> Vec<Value> {
    [messages, more].concat()
}

struct Recording {
    recorder: Recorder,
    /// The published changes to turns, each with the kind of its turn.
    updates: Vec<String>,
}

/// Records the exchanges on one connection and on one connection each, with
/// and without restarts, and expects the same turns every time.
fn record(exchanges: &[Exchange]) -> Result<Recording> {
    let mut recordings = Vec::new();
    for (reused, restart) in [(true, false), (true, true), (false, false), (false, true)] {
        let mut recorder = Recorder::new()?;
        let mut updates = Vec::new();
        for (index, exchange) in exchanges.iter().enumerate() {
            let body = opened(exchange.messages.clone());
            let bytes = match &exchange.reply {
                Some((content, reason)) => reply(&format!("msg_{index}"), content, reason),
                None => {
                    json!({"type":"error","error":{"type":"rate_limit_error","message":"wait"}})
                        .to_string()
                }
            };
            let status = if exchange.reply.is_some() { 200 } else { 429 };
            let mut events = recorder.events(
                &body,
                Reply {
                    status,
                    ..Reply::json(bytes.as_bytes())
                },
            );
            if reused && let EventKind::RequestStarted { connection_id, .. } = &mut events[0].kind {
                *connection_id = CONNECTION;
            }
            updates.extend(send(recorder.writer.as_mut().unwrap(), false, events)?);
            let turns = recorder.rows("SELECT kind||':'||status FROM turn ORDER BY seq");
            assert_eq!(
                turns.join(","),
                exchange.turns,
                "request {index}, reused connection {reused}, restart {restart}"
            );
            if restart {
                recorder.restart()?;
            }
        }
        let recorder = recorder.close()?;
        assert_eq!(count(&recorder.db, "session"), 1);
        assert_eq!(count(&recorder.db, "capture_issue"), 0);
        let updates = updates
            .into_iter()
            .filter(|event| event.kind != ModelEventKind::StepCompleted)
            .filter_map(|event| Some((event.kind, event.turn_id?)))
            .map(|(kind, id)| {
                let turn = recorder.rows(&format!("SELECT kind FROM turn WHERE turn_id='{id}'"));
                format!("{kind:?}:{}", turn[0])
            })
            .collect();
        recordings.push(Recording { recorder, updates });
    }
    let first = recordings.remove(0);
    for other in recordings {
        assert_eq!(snapshot(&other.recorder.db)?, snapshot(&first.recorder.db)?);
        assert_eq!(other.updates, first.updates);
    }
    Ok(first)
}

/// The user messages of every turn, as `kind:text`.
fn prompts(recorder: &Recorder) -> Vec<String> {
    let mut stmt = recorder
        .db
        .prepare(
            "SELECT t.kind, s.content_hash FROM step s JOIN turn t USING(turn_id)
             WHERE s.kind='UserMessage' ORDER BY t.seq, s.seq",
        )
        .unwrap();
    stmt.query_map([], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
    })
    .unwrap()
    .map(|row| {
        let (kind, hash) = row.unwrap();
        format!("{kind}:{}", blob(&recorder.dir, &recorder.db, &hash))
    })
    .collect()
}

#[test]
fn a_side_request_leaves_pending_work_active() -> Result<()> {
    let work = [prompt("work"), assistant(bash("call_1"))];
    // Without a marker, only the next main request shows that it was a side request.
    for (side, during) in [
        (SUGGESTION, "work:active,side:completed"),
        ("unmarked branch", "work:terminated,work:completed"),
    ] {
        let recording = record(&[
            calling(work[..1].to_vec(), bash("call_1"), "work:active"),
            answered(followed(&work, &[prompt(side)]), "commit it", during),
            answered(
                followed(&work, &[result("call_1")]),
                "Done.",
                "work:completed,side:completed",
            ),
        ])?;
        assert_eq!(
            prompts(&recording.recorder),
            ["work:work".to_owned(), format!("side:{side}")]
        );
        let ended = recording
            .updates
            .iter()
            .filter(|update| update.starts_with("TurnTerminated"))
            .count();
        assert_eq!(ended, usize::from(side != SUGGESTION));
    }
    Ok(())
}

#[test]
fn side_requests_do_not_join_the_conversation() -> Result<()> {
    let main = [prompt("run the commands"), said("Summary.")];
    for (sides, third) in [
        (
            [SUGGESTION, RECAP],
            "work:completed,side:completed,side:completed",
        ),
        (
            ["Suggest a next step.", "Suggest another step."],
            "work:completed,side:completed,work:completed",
        ),
    ] {
        let second = if sides[0] == SUGGESTION {
            "work:completed,side:completed"
        } else {
            "work:completed,work:completed"
        };
        let Recording { recorder, updates } = record(&[
            answered(main[..1].to_vec(), "Summary.", "work:completed"),
            answered(followed(&main, &[prompt(sides[0])]), "one", second),
            answered(followed(&main, &[prompt(sides[1])]), "two", third),
            answered(
                followed(&main, &[prompt("commit it")]),
                "three",
                "work:completed,side:completed,side:completed,work:completed",
            ),
        ])?;
        assert_eq!(
            prompts(&recorder),
            [
                "work:run the commands".to_owned(),
                format!("side:{}", sides[0]),
                format!("side:{}", sides[1]),
                "work:commit it".to_owned(),
            ]
        );
        let changed = updates.iter().filter(|u| *u == "TurnUpdated:side").count();
        assert_eq!(changed, if sides[0] == SUGGESTION { 0 } else { 2 });
        let recalled = "context_entry e JOIN step target ON target.step_id=e.target_id
             JOIN turn t ON t.turn_id=target.turn_id
             JOIN step context ON context.step_id=e.step_id
             WHERE context.turn_id!=target.turn_id AND t.kind=";
        assert_eq!(count(&recorder.db, &format!("{recalled}'side'")), 0);
        assert!(count(&recorder.db, &format!("{recalled}'work'")) > 0);
    }
    Ok(())
}

#[test]
fn a_failed_side_request_is_retried_or_superseded() -> Result<()> {
    let main = [prompt("work"), said("Summary.")];
    let side = followed(&main, &[prompt(SUGGESTION)]);
    let next = followed(&main, &[prompt("next")]);
    let opening = || {
        [
            answered(main[..1].to_vec(), "Summary.", "work:completed"),
            limited(side.clone(), "work:completed,side:active"),
        ]
    };
    let expected = [
        "work:work".to_owned(),
        format!("side:{SUGGESTION}"),
        "work:next".to_owned(),
    ];

    let mut retried = Vec::from(opening());
    retried.push(answered(
        side.clone(),
        "commit it",
        "work:completed,side:completed",
    ));
    retried.push(answered(
        next.clone(),
        "Done.",
        "work:completed,side:completed,work:completed",
    ));
    assert_eq!(prompts(&record(&retried)?.recorder), expected);

    let mut abandoned = Vec::from(opening());
    abandoned.push(answered(
        next.clone(),
        "Done.",
        "work:completed,side:terminated,work:completed",
    ));
    let Recording { recorder, updates } = record(&abandoned)?;
    assert_eq!(prompts(&recorder), expected);
    assert_eq!(
        recorder.rows("SELECT end_reason FROM turn ORDER BY seq"),
        ["end_turn", "superseded", "end_turn"]
    );
    assert!(updates.contains(&"TurnTerminated:side".to_owned()));
    Ok(())
}

#[test]
fn side_requests_and_a_compaction_repeat_a_tool_history_without_new_steps() -> Result<()> {
    let notice = json!({"role":"system","content":[{"type":"text","text":
        "<task-notification>\n<summary>Command completed</summary>\n</task-notification>"}]});
    let main = [
        prompt("run the commands"),
        assistant(read("call_1")),
        result("call_1"),
        assistant(bash("call_2")),
        result("call_2"),
        notice,
    ];
    let accepted = followed(&main, &[said("Summary."), prompt("commit it")]);
    let pending = followed(&accepted, &[assistant(bash("call_3"))]);
    let finished = followed(&pending, &[result("call_3")]);
    let mut compact = result("call_3");
    let instruction = json!({"type":"text","text":COMPACT});
    compact["content"].as_array_mut().unwrap().push(instruction);
    let Recording { recorder, .. } = record(&[
        calling(main[..1].to_vec(), read("call_1"), "work:active"),
        calling(main[..3].to_vec(), bash("call_2"), "work:active"),
        answered(main.to_vec(), "Summary.", "work:completed"),
        answered(
            followed(&main, &[said("Summary."), prompt(SUGGESTION)]),
            "commit it",
            "work:completed,side:completed",
        ),
        calling(
            accepted.clone(),
            bash("call_3"),
            "work:completed,side:completed,work:active",
        ),
        answered(
            finished.clone(),
            "Summary.",
            "work:completed,side:completed,work:completed",
        ),
        answered(
            followed(&finished, &[said("Summary."), prompt(RECAP)]),
            "recap",
            "work:completed,side:completed,work:completed,side:completed",
        ),
        answered(
            followed(&pending, &[compact]),
            "<analysis>a</analysis>\n<summary>\nAll done.\n</summary>",
            "work:completed,side:completed,work:completed,side:completed,compaction:completed",
        ),
    ])?;
    let kinds = |kind: &str| {
        recorder.rows(&format!(
            "SELECT t.kind||':'||s.direction FROM step s JOIN turn t USING(turn_id)
             WHERE s.kind='{kind}' ORDER BY t.seq, s.seq"
        ))
    };
    // The three results are equal, so their positions tell them apart.
    assert_eq!(
        kinds("ToolResult"),
        ["work:request", "work:request", "work:request"]
    );
    assert_eq!(kinds("ToolCall").len(), 3);
    assert_eq!(kinds("SystemMessage"), ["work:request"]);
    assert_eq!(kinds("CompactionSummary"), ["compaction:response"]);
    Ok(())
}

/// Each result with the ID and content of the call it is linked to.
fn answered_calls(recorder: &Recorder) -> Vec<String> {
    let linked = "FROM step r LEFT JOIN step c ON c.step_id=r.parent_id
         WHERE r.kind='ToolResult' ORDER BY r.rowid";
    let ids = recorder.rows(&format!("SELECT coalesce(c.provider_id,'') {linked}"));
    let hashes = recorder.rows(&format!("SELECT coalesce(c.content_hash,'') {linked}"));
    ids.iter()
        .zip(&hashes)
        .map(|(id, hash)| match hash.as_str() {
            "" => "unlinked".to_owned(),
            hash => format!("{id} {}", blob(&recorder.dir, &recorder.db, hash)),
        })
        .collect()
}

fn shell(id: &str, command: &str) -> Value {
    json!({"type":"tool_use","id":id,"name":"bash","input":{"command":command}})
}

#[test]
fn a_call_that_returns_with_a_shorter_command_is_not_recorded_again() -> Result<()> {
    let made = json!([
        shell("call_1", "cd /work && ls"),
        shell("call_2", "cd /work && pwd")
    ]);
    let returned = json!([shell("call_1", "ls"), shell("call_2", "pwd")]);
    let main = [
        prompt("run the commands"),
        assistant(returned),
        user(json!([
            {"type":"tool_result","tool_use_id":"call_1","content":"a.txt"},
            {"type":"tool_result","tool_use_id":"call_2","content":"/work"}
        ])),
        assistant(json!([shell("call_3", "date")])),
        result("call_3"),
        said("Done."),
        prompt("commit it"),
    ];
    let Recording { recorder, .. } = record(&[
        calling(main[..1].to_vec(), made, "work:active"),
        calling(
            main[..3].to_vec(),
            json!([shell("call_3", "cd /work && date")]),
            "work:active",
        ),
        answered(main[..5].to_vec(), "Done.", "work:completed"),
        answered(main.to_vec(), "Committed.", "work:completed,work:completed"),
    ])?;
    assert_eq!(count(&recorder.db, "step WHERE kind='ToolCall'"), 3);
    assert_eq!(
        answered_calls(&recorder),
        [
            "call_1 bash\n{\"command\":\"cd /work && ls\"}",
            "call_2 bash\n{\"command\":\"cd /work && pwd\"}",
            "call_3 bash\n{\"command\":\"cd /work && date\"}",
        ]
    );
    Ok(())
}

#[test]
fn an_unseen_call_that_reuses_an_id_is_recorded() -> Result<()> {
    let main = [
        prompt("run the commands"),
        assistant(json!([shell("call_1", "ls")])),
        result("call_1"),
        said("Summary."),
        assistant(json!([shell("call_1", "pwd")])),
        result("call_1"),
    ];
    let Recording { recorder, .. } = record(&[
        calling(
            main[..1].to_vec(),
            json!([shell("call_1", "ls")]),
            "work:active",
        ),
        answered(main[..3].to_vec(), "Summary.", "work:completed"),
        answered(main.to_vec(), "Done.", "work:completed"),
    ])?;
    assert_eq!(
        answered_calls(&recorder),
        [
            "call_1 bash\n{\"command\":\"ls\"}",
            "call_1 bash\n{\"command\":\"pwd\"}",
        ]
    );
    Ok(())
}

#[test]
fn a_compaction_beside_an_unseen_result_keeps_the_result_in_history() -> Result<()> {
    let main = [
        prompt("run the commands"),
        said("Summary."),
        prompt("commit it"),
        assistant(read("call_1")),
        user(json!([
            {"type":"tool_result","tool_use_id":"call_1","content":"out"},
            {"type":"text","text":"/compact\n<summary>old</summary>"}
        ])),
    ];
    let side = followed(&main[..2], &[prompt(SUGGESTION)]);
    let Recording { recorder, .. } = record(&[
        answered(main[..1].to_vec(), "Summary.", "work:completed"),
        answered(side.clone(), "commit it", "work:completed,side:completed"),
        calling(
            main[..3].to_vec(),
            read("call_1"),
            "work:completed,side:completed,work:active",
        ),
        answered(
            side,
            "run it",
            "work:completed,side:completed,work:active,side:completed",
        ),
        answered(
            main.to_vec(),
            "## Summary\nMain work completed.",
            "work:completed,side:completed,work:terminated,side:completed,history:active,compaction:completed",
        ),
    ])?;
    assert_eq!(
        recorder.rows(
            "SELECT t.kind||':'||s.kind FROM step s JOIN turn t USING(turn_id)
             WHERE s.kind IN ('ToolResult','CompactionSummary') ORDER BY t.seq, s.seq"
        ),
        ["history:ToolResult", "compaction:CompactionSummary"]
    );
    assert_eq!(count(&recorder.db, "step WHERE kind='ToolCall'"), 1);
    Ok(())
}

#[test]
fn a_continued_session_starts_with_its_compaction_summary() -> Result<()> {
    let messages = [
        prompt(
            "This session is being continued from a previous conversation that ran out of \
             context. The summary below covers the earlier portion of the conversation.\n\n\
             Summary:\n1. Primary Request and Intent:\n   The test quotes `<summary>` and \
             <think>a tag</think>.\n<conversation>\nquoted\n</conversation>\n\n\
             Continue the conversation from where it left off.",
        ),
        said("The last answer before compaction."),
        prompt("first prompt after compaction"),
        said("Summary."),
        prompt("second prompt"),
    ];
    let Recording { recorder, .. } = record(&[
        answered(
            messages[..3].to_vec(),
            "Summary.",
            "history:active,work:completed",
        ),
        answered(
            messages.to_vec(),
            "Done.",
            "history:active,work:completed,work:completed",
        ),
    ])?;
    let steps = recorder.rows(
        "SELECT t.kind||':'||s.kind||':'||s.direction FROM step s JOIN turn t USING(turn_id)
         WHERE s.kind!='UserContext' ORDER BY t.seq, s.seq",
    );
    assert_eq!(
        steps,
        [
            "history:CompactionSummary:request",
            "history:Prose:request",
            "work:UserMessage:request",
            "work:Prose:response",
            "work:UserMessage:request",
            "work:Prose:response",
        ]
    );
    // The tags quoted in the summary are part of its text.
    assert_eq!(
        count(
            &recorder.db,
            "section JOIN step USING(step_id) WHERE step.kind='CompactionSummary'"
        ),
        0
    );
    Ok(())
}

#[test]
fn overlapping_clients_with_equal_call_ids_stay_apart() -> Result<()> {
    let messages = |client: &str| {
        [
            prompt(&format!("Work {client}")),
            assistant(read("call_1")),
            user(json!([{"type":"tool_result","tool_use_id":"call_1",
                         "content":format!("result {client}")}])),
        ]
    };
    for restart in [false, true] {
        let mut recorder = Recorder::new()?;
        for sent in [1, 3] {
            let content = if sent == 1 {
                (read("call_1"), "tool_use")
            } else {
                (assistant_text("Done."), "end_turn")
            };
            let mut pairs = Vec::new();
            for client in ["A", "B"] {
                let id = format!("msg_{client}{sent}");
                let bytes = reply(&id, &content.0, content.1);
                let body = opened(messages(client)[..sent].to_vec());
                pairs.push(recorder.events(&body, Reply::json(bytes.as_bytes())));
            }
            let [a, b] = pairs.try_into().unwrap_or_else(|_| unreachable!());
            // The two exchanges overlap event by event.
            let overlapping = a.into_iter().zip(b).flat_map(|(a, b)| [a, b]).collect();
            recorder.write(overlapping)?;
            if restart {
                recorder.restart()?;
            }
        }
        let recorder = recorder.close()?;
        assert_eq!(count(&recorder.db, "session"), 2);
        assert_eq!(count(&recorder.db, "turn WHERE status='completed'"), 2);
        assert_eq!(count(&recorder.db, "turn"), 2);
        let mut pairs = recorder
            .rows(
                "SELECT opening.content_hash||' '||result.content_hash FROM step result
                 JOIN step call ON call.step_id=result.parent_id AND call.turn_id=result.turn_id
                 JOIN step opening ON opening.turn_id=call.turn_id AND opening.kind='UserMessage'
                 WHERE result.kind='ToolResult' AND call.kind='ToolCall'",
            )
            .iter()
            .map(|row| {
                let (opening, result) = row.split_once(' ').unwrap();
                [opening, result].map(|hash| blob(&recorder.dir, &recorder.db, hash))
            })
            .collect::<Vec<_>>();
        pairs.sort();
        assert_eq!(pairs, [["Work A", "result A"], ["Work B", "result B"]]);
        assert_eq!(recorder.issues(), [""; 0]);
    }
    Ok(())
}

#[test]
fn call_ids_tell_clients_with_equal_histories_apart() -> Result<()> {
    let mut recorder = Recorder::new()?;
    let messages = |call: &str| {
        [
            prompt("Same work"),
            assistant(bash(call)),
            result(call),
            said("Done."),
            prompt("more"),
        ]
    };
    for (sent, content, reason) in [
        (1, None, "tool_use"),
        (3, Some(assistant_text("Done.")), "end_turn"),
        (5, Some(assistant_text("Fine.")), "end_turn"),
    ] {
        for call in ["call_a", "call_b"] {
            let body = opened(messages(call)[..sent].to_vec());
            let content = content.clone().unwrap_or_else(|| bash(call));
            recorder.send(&body, &format!("msg_{call}{sent}"), &content, reason)?;
        }
    }
    let recorder = recorder.close()?;
    assert_eq!(count(&recorder.db, "session"), 2);
    let responses = "SELECT group_concat(DISTINCT response_id) FROM step
         WHERE response_id IS NOT NULL GROUP BY session_id ORDER BY 1";
    assert_eq!(
        recorder.rows(responses),
        [
            "msg_call_a1,msg_call_a3,msg_call_a5",
            "msg_call_b1,msg_call_b3,msg_call_b5",
        ]
    );
    assert_eq!(recorder.issues(), [""; 0]);
    Ok(())
}

#[test]
fn a_new_result_finds_its_call_when_another_client_matches_the_history() -> Result<()> {
    let mut recorder = Recorder::new()?;
    let opening = prompt("Same opening");
    recorder.disconnect(&opened(vec![opening.clone()]), "msg_other")?;
    recorder.send(
        &opened(vec![opening.clone()]),
        "msg_1",
        &read("call_1"),
        "tool_use",
    )?;
    // The client repeats its thinking as text, so only the opening matches.
    let repeated = json!([
        {"type":"text","text":"plan"},
        {"type":"text","text":"Hello"},
        read("call_1")[2]
    ]);
    recorder.send(
        &opened(vec![opening, assistant(repeated), result("call_1")]),
        "msg_2",
        &assistant_text("Done."),
        "end_turn",
    )?;
    let recorder = recorder.close()?;
    assert_eq!(count(&recorder.db, "session"), 2);
    assert_eq!(
        recorder.rows(
            "SELECT group_concat(DISTINCT response_id) FROM step
             WHERE response_id IS NOT NULL GROUP BY session_id"
        ),
        ["msg_1,msg_2"]
    );
    assert_eq!(
        count(
            &recorder.db,
            "step WHERE kind='ToolResult' AND parent_id IS NOT NULL"
        ),
        1
    );
    Ok(())
}

#[test]
fn an_equal_opening_on_another_connection_is_another_conversation() -> Result<()> {
    let mut recorder = Recorder::new()?;
    for id in ["msg_1", "msg_2"] {
        let body = opened(vec![prompt("Same opening")]);
        recorder.send(&body, id, &read("call_1"), "tool_use")?;
    }
    let recorder = recorder.close()?;
    assert_eq!(count(&recorder.db, "session"), 2);
    assert_eq!(count(&recorder.db, "turn WHERE status='active'"), 2);
    Ok(())
}
