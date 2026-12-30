use std::path::Path;
use std::process::Command;

use super::*;
use threadline_store::conversation::{ResponseOutcome, Section, Usage};

const SMALL: Usage = Usage {
    prompt_tokens: Some(3),
    completion_tokens: Some(2),
    total_tokens: Some(5),
    reasoning_tokens: None,
    cached_tokens: None,
    cache_write_tokens: None,
    cache_write_5m_tokens: None,
    cache_write_1h_tokens: None,
    extra_hash: None,
};

fn sse(events: &[Value]) -> String {
    events
        .iter()
        .map(|event| {
            let kind = event["type"].as_str().unwrap();
            format!("event: {kind}\ndata: {event}\n\n")
        })
        .collect()
}

fn opening() -> Value {
    json!({"type":"message_start","message":{
        "id":"msg_1","type":"message","role":"assistant","model":"served","content":[],
        "stop_reason":null,"usage":{"input_tokens":3,"output_tokens":1}
    }})
}

fn block(index: usize, start: Value, deltas: &[Value]) -> Vec<Value> {
    let mut events = partial(index, start, deltas);
    events.push(json!({"type":"content_block_stop","index":index}));
    events
}

fn partial(index: usize, start: Value, deltas: &[Value]) -> Vec<Value> {
    let mut events =
        vec![json!({"type":"content_block_start","index":index,"content_block":start})];
    for delta in deltas {
        events.push(json!({"type":"content_block_delta","index":index,"delta":delta}));
    }
    events
}

fn closing(reason: &str) -> Vec<Value> {
    vec![
        json!({"type":"message_delta","delta":{"stop_reason":reason},"usage":{"output_tokens":2}}),
        json!({"type":"message_stop"}),
    ]
}

fn text_block(index: usize, text: &str) -> Vec<Value> {
    let delta = json!({"type":"text_delta","text":text});
    block(index, json!({"type":"text","text":""}), &[delta])
}

fn input_delta(piece: &str) -> Value {
    json!({"type":"input_json_delta","partial_json":piece})
}

fn message(content: Value, reason: &str) -> String {
    json!({
        "id":"msg_1","type":"message","role":"assistant","model":"served","content":content,
        "stop_reason":reason,"usage":{"input_tokens":3,"output_tokens":2}
    })
    .to_string()
}

fn anthropic(reply: Reply) -> Reply {
    Reply {
        protocol: Protocol::Anthropic,
        ..reply
    }
}

fn stream(body: &str) -> Reply<'_> {
    anthropic(Reply::sse(body.as_bytes()))
}

fn prompt() -> Vec<u8> {
    json!({"messages":[user(json!("go"))]})
        .to_string()
        .into_bytes()
}

fn blocks(events: &[ParsedEvent]) -> Vec<Section> {
    let mut found = Vec::new();
    for event in events {
        if let ParsedEvent::ResponseBlock { ordinal, block, .. } = event {
            assert_eq!(*ordinal, found.len());
            found.push(block.clone());
        }
    }
    found
}

fn contents(dir: &TempDir, db: &Connection, sections: &[Section]) -> Vec<(String, String)> {
    sections
        .iter()
        .map(|s| (s.kind.clone(), blob(dir, db, &s.content_hash)))
        .collect()
}

fn owned(parts: &[(&str, &str)]) -> Vec<(String, String)> {
    parts
        .iter()
        .map(|(kind, text)| (kind.to_string(), text.to_string()))
        .collect()
}

struct Finish {
    outcome: ResponseOutcome,
    reason: Option<String>,
    usage: Option<Usage>,
}

fn finish(events: &[ParsedEvent]) -> Option<Finish> {
    let mut found = events.iter().filter_map(|event| match event {
        ParsedEvent::ResponseComplete {
            outcome,
            finish_reason,
            usage,
            sections,
            provider_message,
            ..
        } => {
            assert!(sections.is_empty() && provider_message.is_none());
            Some(Finish {
                outcome: outcome.clone(),
                reason: finish_reason.clone(),
                usage: usage.clone(),
            })
        }
        _ => None,
    });
    let first = found.next();
    assert!(found.next().is_none());
    first
}

fn full_stream() -> String {
    let mut events = vec![json!({"type":"message_start","message":{
        "id":"msg_1","type":"message","role":"assistant","model":"served","content":[],
        "usage":{"input_tokens":100,"cache_read_input_tokens":800,
            "cache_creation_input_tokens":50,"output_tokens":1,
            "cache_creation":{"ephemeral_5m_input_tokens":40,"ephemeral_1h_input_tokens":10}}
    }})];
    events.push(json!({"type":"ping"}));
    events.extend(block(
        0,
        json!({"type":"thinking","thinking":"","signature":""}),
        &[
            json!({"type":"thinking_delta","thinking":"plan"}),
            json!({"type":"signature_delta","signature":"si"}),
            json!({"type":"signature_delta","signature":"g"}),
        ],
    ));
    events.extend(block(
        1,
        json!({"type":"text","text":""}),
        &[
            json!({"type":"text_delta","text":"Hel"}),
            json!({"type":"text_delta","text":"lö"}),
        ],
    ));
    events.extend(block(
        2,
        json!({"type":"tool_use","id":"call_1","name":"read","input":{}}),
        &[input_delta("{\"path\":"), input_delta("\"a\"}")],
    ));
    events.extend(block(
        3,
        json!({"type":"server_tool_use","id":"srv_1","name":"web_search","input":{}}),
        &[input_delta(""), input_delta("{\"q\":\"x\"}")],
    ));
    events.extend(block(
        4,
        json!({"type":"web_search_tool_result","tool_use_id":"srv_1","content":[{"url":"u"}]}),
        &[],
    ));
    events.push(json!({"type":"message_delta",
        "delta":{"stop_reason":"tool_use","container":{"id":"c"}},
        "usage":{"input_tokens":null,"output_tokens":9,"iterations":[1],
            "output_tokens_details":{"thinking_tokens":4}}}));
    events.push(json!({"type":"message_stop"}));
    sse(&events)
}

#[test]
fn split_and_compressed_streams_preserve_blocks_identity_and_usage() -> Result<()> {
    let body = full_stream();
    for (coding, width) in [
        ("identity", 1),
        ("identity", usize::MAX),
        ("gzip", 7),
        ("br", usize::MAX),
    ] {
        let (dir, mut writer, db) = store()?;
        let bytes = encoding::encode(coding, body.as_bytes());
        let reply = Reply {
            coding,
            width,
            ..anthropic(Reply::sse(&bytes))
        };
        send(&mut writer, false, reply.events(A, &prompt()))?;
        writer.close()?;
        let events = recorded(&db, A);
        let found = blocks(&events);
        let search =
            json!({"type":"server_tool_use","id":"srv_1","name":"web_search","input":{"q":"x"}});
        let result =
            json!({"type":"web_search_tool_result","tool_use_id":"srv_1","content":[{"url":"u"}]});
        assert_eq!(
            contents(&dir, &db, &found),
            owned(&[
                ("Thinking", "plan"),
                ("Prose", "Hellö"),
                ("ToolCall", "read\n{\"path\":\"a\"}"),
                ("ProviderToolCall", &search.to_string()),
                ("ProviderToolResult", &result.to_string()),
            ])
        );
        let indexes: Vec<_> = found.iter().map(|s| s.provider_index.unwrap()).collect();
        assert_eq!(indexes, [0, 1, 2, 3, 4]);
        assert!(found.iter().all(|s| s.provider_type.is_some()));
        assert_eq!(found[2].provider_id.as_deref(), Some("call_1"));
        assert_eq!(found[3].provider_id.as_deref(), Some("srv_1"));
        assert_eq!(found[4].call_id.as_deref(), Some("srv_1"));
        let extra = |hash: &Option<String>| -> Value {
            serde_json::from_str(&blob(&dir, &db, hash.as_ref().unwrap())).unwrap()
        };
        assert_eq!(extra(&found[0].extra_hash), json!({"signature":"sig"}));
        assert!(events.iter().any(|event| matches!(event,
            ParsedEvent::ResponseBlock { ordinal: 2, name: Some(name), .. } if name == "read")));
        assert!(
            !events
                .iter()
                .any(|event| matches!(event, ParsedEvent::ToolCall { .. }))
        );
        let finished = finish(&events).unwrap();
        assert_eq!(finished.outcome, ResponseOutcome::Complete);
        assert_eq!(finished.reason.as_deref(), Some("tool_use"));
        let usage = finished.usage.unwrap();
        assert_eq!(
            extra(&usage.extra_hash),
            json!({"iterations":[1],"input_tokens":null})
        );
        assert_eq!(
            usage,
            Usage {
                prompt_tokens: Some(950),
                completion_tokens: Some(9),
                total_tokens: Some(959),
                reasoning_tokens: Some(4),
                cached_tokens: Some(800),
                cache_write_tokens: Some(50),
                cache_write_5m_tokens: Some(40),
                cache_write_1h_tokens: Some(10),
                extra_hash: usage.extra_hash.clone(),
            }
        );
        assert!(events.iter().any(|event| matches!(event,
            ParsedEvent::ResponseComplete {
                response_id: Some(id), served_model: Some(model), extra_hash: Some(rest), ..
            } if id == "msg_1" && model == "served"
                && extra(&Some(rest.clone())) == json!({"container":{"id":"c"}}))));
        assert_eq!(count(&db, "turn WHERE status='active'"), 1);
        assert_eq!(count(&db, "capture_issue"), 0);
        assert!(verify(dir.path())?.problems.is_empty());
    }
    Ok(())
}

// The start event, the deltas, and the block the client sends back.
fn block_forms() -> Vec<(Value, Vec<Value>, Value)> {
    let call = |kind: &str| {
        (
            json!({"type":kind,"id":kind,"name":"n","input":{}}),
            vec![input_delta("{\"b\":1,"), input_delta("\"a\":[2]}")],
            json!({"type":kind,"id":kind,"name":"n","input":{"a":[2],"b":1}}),
        )
    };
    let whole = |value: Value| (value.clone(), vec![], value);
    let mut forms = vec![
        (
            json!({"type":"thinking","thinking":"","signature":""}),
            vec![
                json!({"type":"thinking_delta","thinking":"why "}),
                json!({"type":"signature_delta","signature":"s1"}),
            ],
            json!({"type":"thinking","thinking":"why ","signature":"s1"}),
        ),
        (
            json!({"type":"thinking","thinking":"","signature":""}),
            vec![json!({"type":"signature_delta","signature":"s2"})],
            json!({"type":"thinking","thinking":"","signature":"s2"}),
        ),
        (
            json!({"type":"text","text":""}),
            vec![
                json!({"type":"text_delta","text":"one <thi"}),
                json!({"type":"text_delta","text":"nk>two</think> three\n"}),
                json!({"type":"citations_delta","citation":{"url":"a"}}),
                json!({"type":"citations_delta","citation":{"url":"b"}}),
            ],
            json!({"type":"text","text":"one <think>two</think> three\n",
                "citations":[{"url":"a"},{"url":"b"}]}),
        ),
        call("tool_use"),
        call("server_tool_use"),
        whole(
            json!({"type":"web_search_tool_result","tool_use_id":"server_tool_use","content":[]}),
        ),
        call("mcp_tool_use"),
        whole(json!({"type":"mcp_tool_result","tool_use_id":"mcp_tool_use","content":[]})),
        whole(json!({"type":"advisor_tool_result","tool_use_id":"server_tool_use","content":{}})),
        (
            json!({"type":"compaction","content":null,"encrypted_content":null}),
            vec![json!({"type":"compaction_delta","content":"sum","encrypted_content":"e"})],
            json!({"type":"compaction","content":"sum","encrypted_content":"e"}),
        ),
        (
            json!({"type":"compaction","content":""}),
            vec![json!({"type":"compaction_delta","content":null})],
            json!({"type":"compaction","content":null}),
        ),
        whole(json!({"type":"redacted_thinking","data":"d"})),
        whole(json!({"type":"fallback","to":{"model":"m"}})),
        whole(json!({"type":"container_upload","file_id":"f"})),
        whole(json!({"type":"document","source":{"type":"text","data":"d"}})),
        whole(json!({"type":"search_result","source":"s","title":"t","content":[]})),
        whole(json!({"type":"browser_state","state":{"url":"u"}})),
        whole(json!({"type":"tool_reference","tool_name":"n"})),
        whole(json!({"type":"future_block","value":1})),
    ];
    for kind in [
        "web_fetch",
        "code_execution",
        "bash_code_execution",
        "text_editor_code_execution",
        "tool_search",
    ] {
        let kind = format!("{kind}_tool_result");
        forms.push(whole(
            json!({"type":kind,"tool_use_id":"server_tool_use","content":{"type":kind}}),
        ));
    }
    forms
}

#[test]
fn streamed_json_and_replayed_blocks_are_identical() -> Result<()> {
    let forms = block_forms();
    let mut events = vec![opening()];
    for (index, (start, deltas, _)) in forms.iter().enumerate() {
        events.extend(block(index, start.clone(), deltas));
    }
    events.extend(closing("tool_use"));
    let streamed = sse(&events);
    let replay: Vec<_> = forms.into_iter().map(|(_, _, block)| block).collect();
    let json = message(json!(replay), "tool_use");
    let next = json!({"messages":[
        user(json!([image(), {"type":"text","text":"go"}])),
        assistant(json!(replay)),
        user(json!([{"type":"tool_result","tool_use_id":"tool_use","content":"out"}]))
    ]});
    let first = json!({"messages":[next["messages"][0]]}).to_string();
    let next = next.to_string();
    let mut previous = None;
    for reply in [stream(&streamed), anthropic(Reply::json(json.as_bytes()))] {
        let (dir, mut writer, db) = store()?;
        send(&mut writer, false, reply.events(A, first.as_bytes()))?;
        let found = blocks(&recorded(&db, A));
        assert_eq!(
            found.len(),
            replay.len() + 2,
            "inline thinking splits the text"
        );
        if let Some(previous) = previous.replace(found.clone()) {
            assert_eq!(found, previous);
        }
        let done = message(json!([]), "end_turn");
        let b = Uuid::from_u128(A.as_u128() + 1);
        let last = anthropic(Reply::json(done.as_bytes()));
        send(&mut writer, false, last.events(b, next.as_bytes()))?;
        writer.close()?;

        let request = recorded(&db, b)
            .into_iter()
            .find_map(|event| match event {
                ParsedEvent::RequestComplete { request, .. } => request,
                _ => None,
            })
            .unwrap();
        let mut replayed = Vec::new();
        for message in request.messages.iter().filter(|m| m.role == "assistant") {
            for run in &message.runs {
                replayed.push((
                    run.content_hash.clone(),
                    run.provider_index,
                    run.extra_hash.clone(),
                ));
            }
            for call in &message.calls {
                replayed.push((
                    call.content_hash.clone(),
                    Some(call.index),
                    call.extra_hash.clone(),
                ));
            }
        }
        let expected: Vec<_> = found
            .into_iter()
            .map(|s| (s.content_hash, s.provider_index, s.extra_hash))
            .collect();
        assert_eq!(replayed, expected);

        assert_eq!(count(&db, "session"), 1);
        assert_eq!(count(&db, "turn WHERE kind='history'"), 0);
        assert_eq!(
            text(
                &db,
                "SELECT kind FROM step WHERE direction='request' ORDER BY rowid"
            ),
            ["UserContext", "UserMessage", "ToolResult"]
        );
        assert_eq!(
            count(&db, "step WHERE direction='response'"),
            expected.len() as i64
        );
        assert_eq!(count(&db, "capture_issue"), 0);
        assert!(verify(dir.path())?.problems.is_empty());
    }
    Ok(())
}

#[test]
fn unknown_deltas_and_events_are_kept_beside_the_block() -> Result<()> {
    let start = json!({"type":"future_block","value":1});
    let delta = json!({"type":"future_delta","part":"x"});
    let mut events = vec![opening(), json!({"type":"future_event","index":4})];
    events.extend(block(0, start.clone(), std::slice::from_ref(&delta)));
    events.extend(closing("end_turn"));
    let (dir, mut writer, db) = store()?;
    let body = sse(&events);
    send(&mut writer, false, stream(&body).events(A, &prompt()))?;
    let found = blocks(&recorded(&db, A));
    assert_eq!(blob(&dir, &db, &found[0].content_hash), start.to_string());
    let extra: Value =
        serde_json::from_str(&blob(&dir, &db, found[0].extra_hash.as_ref().unwrap()))?;
    assert_eq!(extra, json!({"deltas":[delta]}));
    assert_eq!(count(&db, "capture_issue"), 0);
    Ok(())
}

#[test]
fn the_end_of_the_message_decides_the_outcome() -> Result<()> {
    use ResponseOutcome::*;
    let events = |parts: Vec<Vec<Value>>| {
        let mut events = vec![opening()];
        events.extend(parts.into_iter().flatten());
        sse(&events)
    };
    let tool = json!({"type":"tool_use","id":"c","name":"read","input":{}});
    let said = || text_block(0, "said");
    let open_text = partial(1, json!({"type":"text","text":"open"}), &[]);
    let cut = |deltas: &[Value]| block(1, tool.clone(), deltas);
    let error = json!({"type":"error","error":{"type":"overloaded_error","message":"busy"}});
    let unsupported = "data: {broken\n\n";
    type Case<'a> = (
        &'a str,
        String,
        ResponseOutcome,
        Option<&'a str>,
        Vec<&'a str>,
        &'a str,
    );
    let cases: Vec<Case> = vec![
        (
            "end",
            events(vec![said(), closing("end_turn")]),
            Complete,
            Some("end_turn"),
            vec!["said"],
            "completed",
        ),
        (
            "pause",
            events(vec![said(), closing("pause_turn")]),
            Complete,
            Some("pause_turn"),
            vec!["said"],
            "active",
        ),
        (
            "empty refusal",
            events(vec![closing("refusal")]),
            Complete,
            Some("refusal"),
            vec![],
            "completed",
        ),
        (
            "empty input",
            events(vec![said(), cut(&[input_delta("")]), closing("tool_use")]),
            Complete,
            Some("tool_use"),
            vec!["said", "read\n{}"],
            "active",
        ),
        (
            "cut-off call",
            events(vec![
                said(),
                cut(&[input_delta("{\"p\":\"")]),
                closing("max_tokens"),
            ]),
            Incomplete,
            Some("max_tokens"),
            vec!["said"],
            "active",
        ),
        (
            "unended call",
            events(vec![
                said(),
                partial(1, tool.clone(), &[input_delta("{\"p\":")]),
                closing("max_tokens"),
            ]),
            Incomplete,
            Some("max_tokens"),
            vec!["said"],
            "active",
        ),
        (
            "no message_stop",
            events(vec![said(), open_text.clone()]),
            Incomplete,
            None,
            vec!["said", "open"],
            "active",
        ),
        (
            "reason without stop",
            events(vec![said(), closing("end_turn")[..1].to_vec()]),
            Incomplete,
            Some("end_turn"),
            vec!["said"],
            "active",
        ),
        (
            "[DONE] without stop",
            events(vec![said()]) + "data: [DONE]\n\n",
            Incomplete,
            None,
            vec!["said"],
            "active",
        ),
        (
            "call without input",
            events(vec![said(), partial(1, tool.clone(), &[])]),
            Incomplete,
            None,
            vec!["said"],
            "active",
        ),
        (
            "error event",
            events(vec![said(), open_text, vec![error]]),
            ProviderError,
            None,
            vec!["said", "open"],
            "active",
        ),
        (
            "malformed",
            events(vec![said()]) + unsupported,
            Incomplete,
            None,
            vec!["said"],
            "active",
        ),
        (
            "truncated",
            events(vec![said()]) + "data: {\"type\":\"message_stop\"}",
            Incomplete,
            None,
            vec!["said"],
            "active",
        ),
        (
            "missing block",
            events(vec![
                said(),
                vec![json!({"type":"content_block_delta","index":7,"delta":{}})],
            ]),
            Incomplete,
            None,
            vec!["said"],
            "active",
        ),
        (
            "after the end",
            events(vec![said(), closing("end_turn")]) + unsupported,
            Complete,
            Some("end_turn"),
            vec!["said"],
            "completed",
        ),
    ];
    for (name, body, outcome, reason, sections, status) in cases {
        for coding in ["identity", "gzip"] {
            let (dir, mut writer, db) = store()?;
            let bytes = encoding::encode(coding, body.as_bytes());
            let reply = Reply {
                coding,
                ..anthropic(Reply::sse(&bytes))
            };
            send(&mut writer, false, reply.events(A, &prompt()))?;
            writer.close()?;
            let events = recorded(&db, A);
            let finished = finish(&events).unwrap();
            assert_eq!(finished.outcome, outcome, "{name}");
            assert_eq!(finished.reason.as_deref(), reason, "{name}");
            if reason.is_some() {
                assert_eq!(finished.usage, Some(SMALL), "{name}");
            }
            let stored: Vec<_> = contents(&dir, &db, &blocks(&events))
                .into_iter()
                .map(|(_, text)| text)
                .collect();
            assert_eq!(stored, sections, "{name}");
            assert_eq!(text(&db, "SELECT status FROM turn"), [status], "{name}");
            let issues = i64::from(outcome == Incomplete);
            assert_eq!(
                count(&db, "capture_issue WHERE stage='response'"),
                issues,
                "{name}"
            );
            assert!(verify(dir.path())?.problems.is_empty());
        }
    }
    Ok(())
}

#[test]
fn json_messages_and_provider_errors_have_the_same_outcomes() -> Result<()> {
    use ResponseOutcome::*;
    let error = json!({"type":"error","error":{"type":"api_error"}}).to_string();
    for (status, body, outcome, turn) in [
        (
            200,
            message(json!([{"type":"text","text":"hi"}]), "end_turn"),
            Complete,
            "completed",
        ),
        (200, message(json!([]), "refusal"), Complete, "completed"),
        (200, error.clone(), ProviderError, "active"),
        (529, error, ProviderError, "active"),
        (200, "{".into(), Incomplete, "active"),
        (
            200,
            json!({"type":"message"}).to_string(),
            Incomplete,
            "active",
        ),
        (200, json!({"content":[]}).to_string(), Incomplete, "active"),
    ] {
        let (_dir, mut writer, db) = store()?;
        let reply = Reply {
            status,
            ..anthropic(Reply::json(body.as_bytes()))
        };
        send(&mut writer, false, reply.events(A, &prompt()))?;
        assert_eq!(
            finish(&recorded(&db, A)).unwrap().outcome,
            outcome,
            "{body}"
        );
        assert_eq!(text(&db, "SELECT status FROM turn"), [turn], "{body}");
        assert_eq!(
            count(&db, "capture_issue"),
            i64::from(outcome == Incomplete),
            "{body}"
        );
    }
    Ok(())
}

#[test]
fn a_damaged_checksum_prevents_completion() -> Result<()> {
    let mut events = vec![opening()];
    events.extend(text_block(0, "said"));
    events.extend(closing("end_turn"));
    let mut bytes = encoding::encode("gzip", sse(&events).as_bytes());
    bytes.truncate(bytes.len() - 4);
    let (_dir, mut writer, db) = store()?;
    let reply = Reply {
        coding: "gzip",
        ..anthropic(Reply::sse(&bytes))
    };
    send(&mut writer, false, reply.events(A, &prompt()))?;
    let events = recorded(&db, A);
    assert_eq!(
        finish(&events).unwrap().outcome,
        ResponseOutcome::Incomplete
    );
    assert_eq!(blocks(&events).len(), 1);
    assert_eq!(count(&db, "turn WHERE status='active'"), 1);
    Ok(())
}

#[test]
fn absent_counts_stay_absent() -> Result<()> {
    for (usage, expected) in [
        (json!({"output_tokens":2}), Some((None, None, Some(2)))),
        (
            json!({"input_tokens":1,"cache_read_input_tokens":4}),
            Some((Some(5), None, None)),
        ),
        (json!({}), None),
    ] {
        let body = json!({"type":"message","content":[],"usage":usage}).to_string();
        let (_dir, mut writer, db) = store()?;
        let reply = anthropic(Reply::json(body.as_bytes()));
        send(&mut writer, false, reply.events(A, &prompt()))?;
        let found = finish(&recorded(&db, A)).unwrap().usage;
        let counts = found.map(|u| (u.prompt_tokens, u.total_tokens, u.completion_tokens));
        assert_eq!(counts, expected, "{body}");
    }
    Ok(())
}

#[test]
fn a_disconnect_keeps_the_finished_and_the_partial_block() -> Result<()> {
    let tool = json!({"type":"tool_use","id":"c","name":"read","input":{}});
    let mut events = vec![opening()];
    events.extend(text_block(0, "done"));
    let mut talking = events.clone();
    talking.extend(partial(
        1,
        json!({"type":"text","text":"par"}),
        &[json!({"type":"text_delta","text":"t"})],
    ));
    let mut calling = events;
    calling.extend(partial(1, tool, &[input_delta("{\"p")]));
    for (events, expected) in [
        (talking, owned(&[("Prose", "done"), ("Prose", "part")])),
        (calling, owned(&[("Prose", "done")])),
    ] {
        let (dir, mut writer, db) = store()?;
        let body = sse(&events);
        let reply = Reply {
            failed: true,
            ..stream(&body)
        };
        send(&mut writer, false, reply.events(A, &prompt()))?;
        writer.close()?;
        let events = recorded(&db, A);
        assert_eq!(contents(&dir, &db, &blocks(&events)), expected);
        assert!(finish(&events).is_none());
        assert!(
            matches!(events.last(), Some(ParsedEvent::UpstreamFailed { sections, .. }) if sections.is_empty())
        );
        assert_eq!(
            count(&db, "step WHERE direction='response'"),
            expected.len() as i64
        );
        assert_eq!(count(&db, "turn WHERE status='active'"), 1);
        assert_eq!(count(&db, "capture_issue"), 0);
        assert!(verify(dir.path())?.problems.is_empty());
    }
    Ok(())
}

#[test]
fn a_disconnect_after_the_end_keeps_the_outcome() -> Result<()> {
    let tool = json!({"type":"tool_use","id":"c","name":"read","input":{}});
    for (input, outcome, steps) in [
        ("{}", ResponseOutcome::Complete, 1),
        ("{\"p\":", ResponseOutcome::Incomplete, 0),
    ] {
        let mut events = vec![opening()];
        events.extend(block(0, tool.clone(), &[input_delta(input)]));
        events.extend(closing("max_tokens"));
        let body = sse(&events);
        let reply = Reply {
            failed: true,
            ..stream(&body)
        };
        let (_dir, mut writer, db) = store()?;
        send(&mut writer, false, reply.events(A, &prompt()))?;
        let finished = finish(&recorded(&db, A)).unwrap();
        assert_eq!(finished.outcome, outcome);
        assert_eq!(finished.reason.as_deref(), Some("max_tokens"));
        assert_eq!(finished.usage, Some(SMALL));
        assert_eq!(count(&db, "step WHERE kind='ToolCall'"), steps);
        assert_eq!(count(&db, "capture_issue"), 1 - steps);
    }
    Ok(())
}

// Records the start of a stream, then waits to be killed with the writer open.
fn worker(root: &Path) -> Result<()> {
    let body = std::env::var("THREADLINE_BODY")?;
    let mut writer = ConversationStore::open(root)?;
    let mut events = stream(&body).events(A, &prompt());
    events.pop();
    send(&mut writer, false, events)?;
    std::fs::write(root.join("committed"), [])?;
    loop {
        std::thread::park();
    }
}

fn kill_after(root: &Path, body: &str) -> Result<()> {
    let mut worker = Command::new(std::env::current_exe()?);
    worker
        .args([
            "--exact",
            "response::a_crash_loses_only_the_block_in_progress",
        ])
        .env("THREADLINE_WORKER_ROOT", root)
        .env("THREADLINE_BODY", body);
    process::kill_after(&mut worker, &root.join("committed"))
}

#[test]
fn a_crash_loses_only_the_block_in_progress() -> Result<()> {
    if let Some(root) = std::env::var_os("THREADLINE_WORKER_ROOT") {
        return worker(Path::new(&root));
    }
    let mut events = vec![opening()];
    events.extend(text_block(0, "a<think>b</think>c"));
    events.extend(text_block(1, "next"));
    let tool = json!({"type":"tool_use","id":"c","name":"read","input":{}});
    events.extend(block(2, tool, &[input_delta("{\"p\":")]));
    events.extend(closing("max_tokens"));
    let body = sse(&events);
    let first = [("Prose", "a"), ("InlineThinking", "b"), ("Prose", "c")];
    let both = [&first[..], &[("Prose", "next")]].concat();
    for (marker, expected) in [
        (
            "event: content_block_start\ndata: {\"content_block\":{\"text\":\"\",\"type\":\"text\"},\"index\":1",
            &first[..],
        ),
        ("event: content_block_stop\ndata: {\"index\":1", &first[..]),
        ("event: message_delta", &both[..]),
        ("event: message_stop", &both[..]),
    ] {
        let dir = tempfile::tempdir()?;
        kill_after(dir.path(), &body[..body.find(marker).unwrap()])?;
        for _ in 0..2 {
            ConversationStore::open(dir.path())?.close()?;
        }
        let db = Connection::open(dir.path().join("store.db"))?;
        let steps =
            "SELECT kind||'|'||content_hash FROM step WHERE direction='response' ORDER BY seq";
        let stored: Vec<_> = text(&db, steps)
            .iter()
            .map(|row| {
                let (kind, hash) = row.split_once('|').unwrap();
                (kind.to_owned(), blob(&dir, &db, hash))
            })
            .collect();
        assert_eq!(stored, owned(expected), "{marker}");
        assert_eq!(count(&db, "capture_issue WHERE kind='interrupted'"), 1);
        assert_eq!(count(&db, "capture_issue"), 1);

        let texts = ["a<think>b</think>c", "next"];
        let kept: Vec<_> = texts[..expected.len() - 2]
            .iter()
            .map(|text| json!({"type":"text","text":text}))
            .collect();
        let next =
            json!({"messages":[user(json!("go")), assistant(json!(kept)), user(json!("on"))]});
        let done = message(json!([]), "end_turn");
        let reply = anthropic(Reply::json(done.as_bytes()));
        let id = Uuid::from_u128(A.as_u128() + 1);
        let mut writer = ConversationStore::open(dir.path())?;
        send(
            &mut writer,
            false,
            reply.events(id, next.to_string().as_bytes()),
        )?;
        writer.close()?;
        assert_eq!(count(&db, "turn WHERE kind='history'"), 0, "{marker}");
        assert_eq!(count(&db, "session"), 1, "{marker}");
        assert_eq!(
            count(&db, "step WHERE kind IN ('Prose','InlineThinking')"),
            expected.len() as i64
        );
        assert!(verify(dir.path())?.problems.is_empty());
    }
    Ok(())
}

#[test]
fn provider_results_link_to_calls_from_responses_history_and_restarts() -> Result<()> {
    let pairs = [
        ("server_tool_use", "web_search_tool_result"),
        ("mcp_tool_use", "mcp_tool_result"),
        ("server_tool_use", "advisor_tool_result"),
    ];
    for (call, result) in pairs {
        let call = json!({"type":call,"id":"srv","name":"n","input":{"q":1}});
        let result = json!({"type":result,"tool_use_id":"srv","content":[]});
        let ask = |messages: Vec<Value>| json!({"messages":messages}).to_string();
        let question = user(json!("go"));
        // The call and its result can be in one response, in two, or only in history.
        let one = message(json!([call, result]), "end_turn");
        let paused = message(json!([call]), "pause_turn");
        let resumed = message(json!([result]), "end_turn");
        let done = message(json!([{"type":"text","text":"ok"}]), "end_turn");
        let resume = ask(vec![question.clone(), assistant(json!([call]))]);
        let history = ask(vec![
            question.clone(),
            assistant(json!([call, result])),
            user(json!("more")),
        ]);
        let first = ask(vec![question.clone()]);
        let cases: [(&str, Vec<(&String, &String)>); 4] = [
            ("one response", vec![(&first, &one), (&history, &done)]),
            (
                "two responses",
                vec![(&first, &paused), (&resume, &resumed)],
            ),
            ("history", vec![(&history, &done), (&history, &done)]),
            ("history call", vec![(&resume, &resumed)]),
        ];
        for (name, exchanges) in cases {
            for restart in [false, true] {
                let (dir, mut writer, db) = store()?;
                for (index, (request, reply)) in exchanges.iter().enumerate() {
                    if restart {
                        writer.close()?;
                        writer = ConversationStore::open(dir.path())?;
                    }
                    let id = Uuid::from_u128(A.as_u128() + index as u128);
                    let reply = anthropic(Reply::json(reply.as_bytes()));
                    send(&mut writer, false, reply.events(id, request.as_bytes()))?;
                }
                writer.close()?;
                let linked = "SELECT call.kind||' '||result.kind FROM step result \
                    JOIN step call ON call.step_id=result.parent_id";
                assert_eq!(
                    text(&db, linked),
                    ["ProviderToolCall ProviderToolResult"],
                    "{name}, restart: {restart}"
                );
                assert_eq!(
                    count(&db, "step WHERE kind LIKE 'ProviderTool%'"),
                    2,
                    "{name}"
                );
                assert_eq!(count(&db, "session"), 1, "{name}");
                assert!(verify(dir.path())?.problems.is_empty());
            }
        }
    }
    Ok(())
}

#[test]
fn a_call_without_input_is_dropped_only_when_interrupted() -> Result<()> {
    let start = |kind: &str, input: Option<Value>| {
        let mut start = json!({"type":kind,"id":"c","name":"read"});
        if let Some(input) = input {
            start["input"] = input;
        }
        start
    };
    for kind in ["tool_use", "server_tool_use", "mcp_tool_use"] {
        for input in [Some(json!({})), Some(Value::Null), None] {
            for ended in [false, true] {
                let mut events = vec![opening()];
                if ended {
                    events.extend(block(0, start(kind, input.clone()), &[]));
                } else {
                    events.extend(partial(0, start(kind, input.clone()), &[]));
                }
                let body = sse(&events);
                let reply = Reply {
                    failed: true,
                    ..stream(&body)
                };
                let (_dir, mut writer, db) = store()?;
                send(&mut writer, false, reply.events(A, &prompt()))?;
                let case = format!("{kind} {input:?} {ended}");
                let kept = usize::from(ended);
                assert_eq!(blocks(&recorded(&db, A)).len(), kept, "{case}");
                assert_eq!(
                    count(&db, "step WHERE direction='response'"),
                    kept as i64,
                    "{case}"
                );
            }
        }
    }
    // Another block can have an unrelated input field.
    let events = [
        vec![opening()],
        partial(0, json!({"type":"future_block","input":{}}), &[]),
    ]
    .concat();
    let body = sse(&events);
    let (_dir, mut writer, db) = store()?;
    let reply = Reply {
        failed: true,
        ..stream(&body)
    };
    send(&mut writer, false, reply.events(A, &prompt()))?;
    assert_eq!(blocks(&recorded(&db, A)).len(), 1);
    Ok(())
}

#[test]
fn malformed_streams_are_incomplete_and_keep_valid_blocks() -> Result<()> {
    let said = || text_block(0, "said");
    let prose = json!({"type":"text","text":""});
    let tool = json!({"type":"tool_use","id":"c","name":"read","input":{}});
    let bad = |start: &Value, delta: Value| block(1, start.clone(), &[delta]);
    let malformed = "malformed content block";
    // The third value tells whether parsing continues to the end of the message.
    let cases = [
        ("missing message start", vec![], false),
        (
            "repeated message start",
            vec![vec![opening()], said(), vec![opening()]],
            false,
        ),
        (
            "missing content block",
            vec![
                vec![opening()],
                said(),
                vec![json!({"type":"content_block_stop","index":4})],
            ],
            false,
        ),
        (
            "repeated content block",
            vec![vec![opening()], said(), text_block(0, "again")],
            false,
        ),
        (
            malformed,
            vec![
                vec![opening()],
                said(),
                block(1, json!({"type":"text"}), &[]),
            ],
            true,
        ),
        (
            malformed,
            vec![
                vec![opening()],
                said(),
                bad(&prose, json!({"type":"text_delta","text":5})),
            ],
            true,
        ),
        (
            malformed,
            vec![
                vec![opening()],
                said(),
                bad(&tool, json!({"type":"input_json_delta","partial_json":5})),
            ],
            true,
        ),
        (
            malformed,
            vec![
                vec![opening()],
                said(),
                bad(&tool, json!({"type":"input_json_delta"})),
            ],
            true,
        ),
    ];
    for (detail, parts, finished) in cases {
        let kept: &[(&str, &str)] = if parts.is_empty() {
            &[]
        } else {
            &[("Prose", "said")]
        };
        let events = [parts.concat(), closing("end_turn")].concat();
        let body = sse(&events);
        let (dir, mut writer, db) = store()?;
        send(&mut writer, false, stream(&body).events(A, &prompt()))?;
        let events = recorded(&db, A);
        let end = finish(&events).unwrap();
        assert_eq!(end.outcome, ResponseOutcome::Incomplete, "{body}");
        assert_eq!(end.reason.is_some(), finished, "{body}");
        assert_eq!(end.usage == Some(SMALL), finished, "{body}");
        assert_eq!(contents(&dir, &db, &blocks(&events)), owned(kept), "{body}");
        assert_eq!(
            text(&db, "SELECT stage||' '||detail FROM capture_issue"),
            [format!("response {detail}")],
            "{body}"
        );
        assert_eq!(text(&db, "SELECT status FROM turn"), ["active"], "{body}");
    }
    Ok(())
}

#[test]
fn an_abandoned_upload_keeps_the_outcome_of_an_early_response() -> Result<()> {
    let tool = json!({"type":"tool_use","id":"c","name":"read","input":{}});
    for (input, outcome, calls) in [
        ("{}", ResponseOutcome::Complete, 1),
        ("{\"p\":", ResponseOutcome::Incomplete, 0),
    ] {
        let mut events = vec![opening()];
        events.extend(block(0, tool.clone(), &[input_delta(input)]));
        events.extend(closing("max_tokens"));
        let body = sse(&events);
        let reply = Reply {
            failed: true,
            ..stream(&body)
        };
        let mut events = reply.events(A, &prompt());
        events.remove(2);
        for (sequence, event) in events.iter_mut().enumerate() {
            event.sequence = sequence as u64;
            if let EventKind::Failed { body, .. } = &mut event.kind {
                body.request_complete = false;
            }
        }
        let (dir, mut writer, db) = store()?;
        send(&mut writer, false, events)?;
        writer.close()?;
        let events = recorded(&db, A);
        let end = finish(&events).unwrap();
        assert_eq!(end.outcome, outcome);
        assert_eq!(end.reason.as_deref(), Some("max_tokens"));
        assert_eq!(end.usage, Some(SMALL));
        assert_eq!(blocks(&events).len(), calls);
        assert!(matches!(
            events.last(),
            Some(ParsedEvent::UpstreamFailed { .. })
        ));
        assert_eq!(count(&db, "capture_issue"), 1 - calls as i64);
        assert_eq!(count(&db, "session"), 0);
        assert_eq!(count(&db, "turn"), 0);
        assert!(verify(dir.path())?.problems.is_empty());
    }
    Ok(())
}

#[test]
fn compressed_replies_derive_the_same_steps_with_and_without_raw() -> Result<()> {
    let provider = message(
        json!([
            {"type":"thinking","thinking":"plan","signature":"s"},
            {"type":"server_tool_use","id":"srv","name":"web_search","input":{"q":"x"}},
            {"type":"web_search_tool_result","tool_use_id":"srv","content":[]},
            {"type":"text","text":"found"}
        ]),
        "end_turn",
    );
    let signature = json!({"type":"signature_delta","signature":"opaque"});
    let tool = json!({"type":"tool_use","id":"c","name":"read","input":{}});
    let mut events = vec![opening()];
    events.extend(block(
        0,
        json!({"type":"thinking","thinking":"","signature":""}),
        &[signature],
    ));
    events.extend(block(1, tool, &[input_delta("{}")]));
    events.extend(closing("tool_use"));
    for (streaming, body, kinds) in [
        (
            true,
            full_stream(),
            "Thinking Prose ToolCall ProviderToolCall ProviderToolResult",
        ),
        (
            false,
            provider,
            "Thinking ProviderToolCall ProviderToolResult Prose",
        ),
        (true, sse(&events), "OpaqueThinking ToolCall"),
    ] {
        let bytes = encoding::encode("gzip", body.as_bytes());
        let mut models = Vec::new();
        for raw in [false, true] {
            let reply = Reply {
                streaming,
                coding: "gzip",
                width: 7,
                ..anthropic(Reply::sse(&bytes))
            };
            let (dir, mut writer, db) = store()?;
            let events = reply.events(A, &prompt());
            let sent = events.len() as i64;
            send(&mut writer, raw, events)?;
            writer.close()?;
            let steps = "SELECT kind FROM step WHERE direction='response' ORDER BY seq";
            assert_eq!(text(&db, steps).join(" "), kinds);
            assert_eq!(count(&db, "capture_issue"), 0);
            assert_eq!(count(&db, "event"), if raw { sent } else { 0 });
            let chunks = "SELECT json_extract(blobs,'$.chunk') FROM event \
                WHERE type='raw_response_chunk' ORDER BY rowid";
            let mut kept = Vec::new();
            for hash in text(&db, chunks) {
                kept.extend(blob_bytes(&dir, &db, &hash));
            }
            assert_eq!(kept, if raw { bytes.clone() } else { vec![] });
            assert!(verify(dir.path())?.problems.is_empty());
            let rows = "SELECT json_array(step_id,turn_id,seq,parent_id,content_hash,bytes,
                provider_id,call_id,provider_type,finish_reason,total_tokens)
                FROM step ORDER BY turn_id,seq";
            models.push(text(&db, rows));
        }
        assert_eq!(models[0], models[1]);
    }
    Ok(())
}
