use super::*;
use threadline_store::conversation::{ModelEvent, ResponseOutcome, Section};
use threadline_transport::events::{BodySummary, Failure, ResponseHeaders};

mod classification;
mod outcomes;
mod recovery;

const PROMPT: &[u8] =
    br#"{"messages":[{"role":"system","content":"guide"},{"role":"user","content":"read both"}]}"#;
const PREFIX: &str = "data: {\"choices\":[{\"delta\":{\"content\":\"the answer\"}}]}\n\n";
const STOP: &str = "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n";
const DONE: &str = "data: [DONE]\n\n";

fn headers(id: Uuid, seq: u64, status: u16, streaming: bool, coding: &str) -> TransportEvent {
    let media = if streaming {
        "text/event-stream; charset=utf-8"
    } else {
        "application/json"
    };
    event(
        id,
        seq,
        EventKind::ResponseStarted {
            status: status.try_into().unwrap(),
            headers: ResponseHeaders {
                provider_request_id: Some("provider".into()),
                lb_request_id: Some("balancer".into()),
                provider_receive_time: Some("time".into()),
            },
            content_headers: ContentHeaders {
                content_type: Some(media.parse().unwrap()),
                content_encoding: vec![coding.parse().unwrap()],
                content_length: None,
            },
        },
    )
}

fn response_chunk(id: Uuid, seq: u64, offset: usize, bytes: &[u8]) -> TransportEvent {
    event(
        id,
        seq,
        EventKind::ResponseChunk {
            offset: offset as u64,
            bytes: bytes.to_vec().into(),
        },
    )
}

fn terminal(id: Uuid, seq: u64, status: u16, body: BodySummary, failed: bool) -> TransportEvent {
    let status = status.try_into().unwrap();
    let kind = if failed {
        EventKind::Failed {
            cause: Failure::DownstreamCancelled,
            provider_status: Some(status),
            proxy_status: None,
            body,
        }
    } else {
        EventKind::Completed { status, body }
    };
    let mut end = event(id, seq, kind);
    end.observed_at += Duration::from_millis(21);
    end
}

struct Reply<'a> {
    bytes: &'a [u8],
    streaming: bool,
    coding: &'a str,
    width: usize,
    status: u16,
    failed: bool,
}

impl<'a> Reply<'a> {
    fn sse(bytes: &'a [u8]) -> Self {
        Self {
            bytes,
            streaming: true,
            coding: "identity",
            width: usize::MAX,
            status: 200,
            failed: false,
        }
    }

    fn json(bytes: &'a [u8]) -> Self {
        Self {
            streaming: false,
            ..Self::sse(bytes)
        }
    }

    fn events(&self, id: Uuid, request: &[u8]) -> Vec<TransportEvent> {
        let mut begin = start(id, CHAT, "identity");
        if let EventKind::RequestStarted { connection_id, .. } = &mut begin.kind {
            *connection_id = Uuid::from_u128(id.as_u128() + 100);
        }
        let mut events = vec![
            begin,
            chunk(id, 1, 0, request),
            complete(id, 2, request.len()),
            headers(id, 3, self.status, self.streaming, self.coding),
        ];
        let mut offset = 0;
        for bytes in self.bytes.chunks(self.width) {
            events.push(response_chunk(id, events.len() as u64, offset, bytes));
            offset += bytes.len();
        }
        let summary = BodySummary {
            request_bytes: request.len() as u64,
            request_complete: true,
            response_bytes: offset as u64,
        };
        events.push(terminal(
            id,
            events.len() as u64,
            self.status,
            summary,
            self.failed,
        ));
        events
    }
}

fn send(
    writer: &mut ConversationStore,
    raw: bool,
    events: Vec<TransportEvent>,
) -> Result<Vec<ModelEvent>> {
    let capture = ExchangeCapture::new(writer);
    let mut capture = if raw { capture.with_raw() } else { capture };
    let mut notifications = Vec::new();
    for event in events {
        notifications.extend(capture.apply(&event)?.1);
    }
    Ok(notifications)
}

fn recorded(db: &Connection, id: Uuid) -> Vec<ParsedEvent> {
    db.prepare("SELECT change_seq FROM parsed_change WHERE exchange_id=?1 ORDER BY change_seq")
        .unwrap()
        .query_map([id.to_string()], |row| row.get(0))
        .unwrap()
        .flat_map(|seq| inputs(db, seq.unwrap()))
        .collect()
}

fn sections(dir: &TempDir, db: &Connection, values: &[Section]) -> Vec<(String, String)> {
    values
        .iter()
        .map(|s| (s.kind.clone(), blob(dir, db, &s.content_hash)))
        .collect()
}

fn expected(parts: &[(&str, &str)]) -> Vec<(String, String)> {
    parts
        .iter()
        .map(|(k, t)| (k.to_string(), t.to_string()))
        .collect()
}

fn response(events: &[ParsedEvent]) -> &ParsedEvent {
    let mut responses = events
        .iter()
        .filter(|e| matches!(e, ParsedEvent::ResponseComplete { .. }));
    let response = responses.next().expect("missing completion");
    assert!(responses.next().is_none());
    response
}

#[test]
fn mixed_frames_preserve_section_order_and_usage_only_tail() -> Result<()> {
    let body = r#"data: {"id":"resp","created":42,"model":"served","vendor":{"x":1},"choices":[{"delta":{"reasoning_content":"field thought","content":"before <think>inline thought</think> after"}}]}

data: {"choices":[{"delta":{"reasoning_content":"call next","content":"calling","tool_calls":[{"index":0,"id":"call_mixed","type":"function","function":{"name":"read","arguments":"{}","vendor":1}}]}}]}

data: {"choices":[{"delta":{},"finish_reason":"stop"}]}

data: {"choices":[],"usage":{"prompt_tokens":8515,"completion_tokens":3,"total_tokens":8518,"total_characters":0,"completion_tokens_details":{"reasoning_tokens":0,"other":4},"prompt_tokens_details":{"cached_tokens":8448}}}

data: [DONE]

"#;
    let (dir, mut writer, db) = store()?;
    let reply = Reply {
        width: 1,
        ..Reply::sse(body.as_bytes())
    };
    send(&mut writer, false, reply.events(A, PROMPT))?;
    let events = recorded(&db, A);
    let ParsedEvent::UpstreamResponded {
        streaming: true,
        status: 200,
        content_encoding,
        provider_request_id,
        lb_request_id,
        provider_receive_time,
        ..
    } = &events[2]
    else {
        panic!()
    };
    assert_eq!(content_encoding.as_deref(), Some("identity"));
    assert_eq!(provider_request_id.as_deref(), Some("provider"));
    assert_eq!(lb_request_id.as_deref(), Some("balancer"));
    assert_eq!(provider_receive_time.as_deref(), Some("time"));
    let ParsedEvent::ToolCall { call, .. } = &events[3] else {
        panic!()
    };
    assert_eq!(call.provider_id, "call_mixed");
    assert_eq!(
        blob(&dir, &db, call.extra_hash.as_ref().unwrap()),
        r#"{"function":{"vendor":1}}"#
    );
    let ParsedEvent::ResponseComplete {
        sections: items,
        response_id,
        response_created,
        served_model,
        usage: Some(usage),
        finish_reason,
        extra_hash,
        outcome,
        res_bytes,
        ..
    } = response(&events)
    else {
        panic!()
    };
    assert_eq!(*outcome, ResponseOutcome::Complete);
    assert_eq!(*res_bytes, body.len() as i64);
    assert_eq!(response_id.as_deref(), Some("resp"));
    assert_eq!(*response_created, Some(42));
    assert_eq!(served_model.as_deref(), Some("served"));
    assert_eq!(finish_reason.as_deref(), Some("stop"));
    assert_eq!(
        blob(&dir, &db, extra_hash.as_ref().unwrap()),
        r#"{"vendor":{"x":1}}"#
    );
    assert_eq!(usage.reasoning_tokens, Some(0));
    assert_eq!(usage.cache_write_tokens, None);
    assert_eq!(usage.cached_tokens, Some(8448));
    assert_eq!(usage.total_tokens, Some(8518));
    assert_eq!(
        blob(&dir, &db, usage.extra_hash.as_ref().unwrap()),
        r#"{"completion_tokens_details":{"other":4},"total_characters":0}"#
    );
    assert_eq!(
        sections(&dir, &db, items),
        expected(&[
            ("Thinking", "field thought"),
            ("Prose", "before"),
            ("InlineThinking", "inline thought"),
            ("Prose", " after"),
            ("Thinking", "call next"),
            ("Prose", "calling"),
            ("ToolCall", "read\n{}")
        ])
    );
    assert!(matches!(
        events.last(),
        Some(ParsedEvent::ExchangeFinished { sections, duration_ms: 21, .. }) if sections.is_empty()
    ));
    assert_eq!(count(&db, "event"), 0);
    assert_eq!(count(&db, "capture_issue"), 0);
    assert_eq!(count(&db, "parsed_change"), 6);
    let rows: i64 = db.query_row(
        "SELECT count(*) FROM step WHERE response_id='resp' AND served_model='served'
         AND prompt_tokens=8515 AND reasoning_tokens=0 AND provider_request_id='provider'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(rows, 7);
    writer.close()
}

#[test]
fn changing_extensions_keep_their_scope_and_order_across_frames() -> Result<()> {
    let body = br#"data: {"vendor":1,"choices":[{"delta":{"content":"a","style":1}}],"usage":{"total_tokens":1,"cost":3}}

data: {"vendor":2,"choices":[{"delta":{"content":"b","style":2}}],"usage":{"total_tokens":2,"cost":4}}

data: {"choices":[{"delta":{"tool_calls":[{"id":"a","function":{"name":"read","arguments":"{","part":1}}]}}]}

data: {"choices":[{"delta":{"tool_calls":[{"function":{"arguments":"}","part":2}}]}}]}

data: [DONE]

"#;
    let (dir, mut writer, db) = store()?;
    send(&mut writer, false, Reply::sse(body).events(A, PROMPT))?;
    let events = recorded(&db, A);
    let ParsedEvent::ToolCall { call, .. } = &events[3] else {
        panic!()
    };
    let ParsedEvent::ResponseComplete {
        extra_hash,
        sections,
        usage: Some(usage),
        ..
    } = response(&events)
    else {
        panic!()
    };
    let extra = |hash: &Option<String>| blob(&dir, &db, hash.as_ref().unwrap());
    assert_eq!(extra(extra_hash), r#"[{"vendor":1},{"vendor":2}]"#);
    assert_eq!(
        extra(&sections[0].extra_hash),
        r#"[{"style":1},{"style":2}]"#
    );
    assert_eq!(extra(&usage.extra_hash), r#"[{"cost":3},{"cost":4}]"#);
    assert_eq!(usage.total_tokens, Some(2));
    assert_eq!(
        extra(&call.extra_hash),
        r#"[{"function":{"part":1}},{"function":{"part":2}}]"#
    );
    writer.close()
}

#[test]
fn split_tags_backticks_utf8_and_multiline_data_keep_literal_examples() -> Result<()> {
    let mut body = String::from(": heartbeat\r\nevent: message\r\n\r\n");
    for piece in [
        "hé ",
        "`",
        "``rs\n<thi",
        "nk>quoted</think>\n``",
        "`\n<thi",
        "nk>idea</thi",
        "nk>yes<",
    ] {
        body.push_str(&format!(
            "data: {{\"choices\":\r\ndata: [{{\"delta\":{{\"content\":{}}}}}]}}\r\n\r\n",
            json!(piece)
        ));
    }
    body.push_str(DONE);
    for width in [1, 13, usize::MAX] {
        let (dir, mut writer, db) = store()?;
        send(
            &mut writer,
            false,
            Reply {
                width,
                ..Reply::sse(body.as_bytes())
            }
            .events(A, PROMPT),
        )?;
        let events = recorded(&db, A);
        let ParsedEvent::ResponseComplete {
            sections: items,
            outcome: ResponseOutcome::Complete,
            ..
        } = response(&events)
        else {
            panic!()
        };
        assert_eq!(
            sections(&dir, &db, items),
            expected(&[
                ("Prose", "hé ```rs\n<think>quoted</think>\n```"),
                ("InlineThinking", "idea"),
                ("Prose", "yes<")
            ])
        );
        writer.close()?;
    }
    Ok(())
}

#[test]
fn json_and_streaming_share_reasoning_prose_and_call_handling() -> Result<()> {
    for key in ["reasoning_content", "reasoning", "think"] {
        let message = json!({
            "role": "assistant",
            key: "thought",
            "content": "yes<think>inline</think>done",
            "custom": {"value": 1},
            "tool_calls": [{"id":"a","function":{"index":4,"name":"read","arguments":"{ \"b\":2, \"a\":1}"}}]
        });
        for streaming in [false, true] {
            let field = if streaming { "delta" } else { "message" };
            let json = json!({"choices":[{field:message,"finish_reason":"tool_calls"}],"usage":{"total_tokens":0}});
            let data = if streaming {
                format!("data: {json}\n\n{DONE}")
            } else {
                json.to_string()
            };
            let (dir, mut writer, db) = store()?;
            send(
                &mut writer,
                false,
                Reply {
                    streaming,
                    width: 2,
                    ..Reply::json(data.as_bytes())
                }
                .events(A, PROMPT),
            )?;
            let events = recorded(&db, A);
            let ParsedEvent::ResponseComplete {
                sections: items,
                usage: Some(usage),
                outcome: ResponseOutcome::Complete,
                ..
            } = response(&events)
            else {
                panic!()
            };
            assert_eq!(
                sections(&dir, &db, items),
                expected(&[
                    ("Thinking", "thought"),
                    ("Prose", "yes"),
                    ("InlineThinking", "inline"),
                    ("Prose", "done"),
                    ("ToolCall", "read\n{\"a\":1,\"b\":2}")
                ])
            );
            assert_eq!(usage.total_tokens, Some(0));
            assert_eq!(usage.prompt_tokens, None);
            assert_eq!(items[4].provider_index, Some(4));
            assert_eq!(
                blob(&dir, &db, items[0].extra_hash.as_ref().unwrap()),
                r#"{"custom":{"value":1}}"#
            );
            assert_eq!(
                db.query_row("SELECT status FROM turn", [], |r| r.get::<_, String>(0))?,
                "active"
            );
            writer.close()?;
        }
    }
    Ok(())
}

const PARALLEL: &str = r#"data: {"id":"resp","model":"served","created":42,"choices":[{"delta":{"reasoning":"secret thought","content":"Verifying the gates"}}]}

data: {"choices":[{"delta":{"content":":","tool_calls":[{"id":"call_a","index":0,"type":"function","function":{"name":"read","arguments":"{\"path\":"}}]}}]}

data: {"choices":[{"delta":{"content":"next","tool_calls":[{"id":"call_b","type":"function","function":{"index":1,"name":"read","arguments":"{\"path\":"}}]}}]}

data: {"choices":[{"delta":{"tool_calls":[{"index":1,"function":{"arguments":"\"b.txt\"}"}},{"index":0,"function":{"arguments":"\"a.txt\"}"}}]}}]}

data: {"choices":[{"delta":{},"finish_reason":"tool_calls"}]}

data: {"choices":[],"usage":{"total_tokens":20,"prompt_tokens":12,"completion_tokens":8}}

data: [DONE]

"#;
const RESULTS: &[u8] = br#"{"messages":[
    {"role":"system","content":"guide"},
    {"role":"user","content":"read both"},
    {"role":"assistant","content":"Verifying the gates:","tool_calls":[
        {"id":"call_a","type":"function","function":{"name":"read","arguments":"{ \"path\" : \"a.txt\" }"}}]},
    {"role":"assistant","content":"next","tool_calls":[
        {"id":"call_b","type":"function","function":{"name":"read","arguments":"{\"path\":\"b.txt\"}"}}]},
    {"role":"tool","content":"b","tool_call_id":"call_b"},
    {"role":"tool","content":"a","tool_call_id":"call_a"}
]}"#;

#[test]
fn parallel_calls_occupy_their_first_fragment_and_replayed_results_find_their_parents() -> Result<()>
{
    let (dir, mut writer, db) = store()?;
    send(
        &mut writer,
        false,
        Reply::sse(PARALLEL.as_bytes()).events(A, PROMPT),
    )?;
    let events = recorded(&db, A);
    let ParsedEvent::ResponseComplete {
        sections: items, ..
    } = response(&events)
    else {
        panic!()
    };
    assert_eq!(
        sections(&dir, &db, items),
        expected(&[
            ("Thinking", "secret thought"),
            ("Prose", "Verifying the gates:"),
            ("ToolCall", "read\n{\"path\":\"a.txt\"}"),
            ("Prose", "next"),
            ("ToolCall", "read\n{\"path\":\"b.txt\"}")
        ])
    );
    assert_eq!(items[2].provider_index, Some(0));
    assert_eq!(items[4].provider_index, Some(1));
    assert!(matches!(
        &events[3..],
        [
            ParsedEvent::ToolCall { .. },
            ParsedEvent::ToolCall { .. },
            ParsedEvent::ResponseComplete { .. },
            ParsedEvent::ExchangeFinished { .. }
        ]
    ));
    send(
        &mut writer,
        false,
        Reply::sse(format!("{PREFIX}{DONE}").as_bytes()).events(B, RESULTS),
    )?;
    check_parents(&db)?;
    writer.close()
}

#[test]
fn only_inline_thinking_is_carried_into_the_next_turn() -> Result<()> {
    let (_dir, mut writer, db) = store()?;
    let first = br#"{"choices":[{"message":{"reasoning":"hidden","content":"<think>inline</think>answer"}}]}"#;
    let next = br#"{"messages":[
        {"role":"system","content":"guide"},
        {"role":"user","content":"read both"},
        {"role":"assistant","content":"<think>inline</think>answer"},
        {"role":"user","content":"again"}
    ]}"#;
    send(&mut writer, false, Reply::json(first).events(A, PROMPT))?;
    send(&mut writer, false, Reply::json(first).events(B, next))?;
    assert_eq!(count(&db, "session"), 1);
    assert_eq!(count(&db, "turn"), 2);
    let mut context = db.prepare(
        "SELECT kind FROM context_entry WHERE kind IN ('Thinking','InlineThinking','Prose')
         ORDER BY position",
    )?;
    let carried = context
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    assert_eq!(carried, ["InlineThinking", "Prose"]);
    writer.close()
}

fn check_parents(db: &Connection) -> Result<()> {
    let parents: i64 = db.query_row(
        "SELECT count(*) FROM step r JOIN step c ON c.step_id=r.parent_id AND c.turn_id=r.turn_id
         WHERE r.kind='ToolResult' AND c.kind='ToolCall' AND c.direction='response'
         AND ((r.call_id='call_a' AND c.provider_id='call_a' AND c.provider_index=0)
           OR (r.call_id='call_b' AND c.provider_id='call_b' AND c.provider_index=1))",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(parents, 2);
    assert_eq!(
        db.query_row("SELECT count(*) FROM step WHERE kind='ToolCall'", [], |r| r
            .get::<_, i64>(0))?,
        2
    );
    assert_eq!(count(db, "turn"), 1);
    assert_eq!(count(db, "session"), 1);
    Ok(())
}

#[test]
fn only_identical_call_occurrences_are_suppressed() -> Result<()> {
    let mut data = String::new();
    for (index, id, args) in [
        (0, "a", "{}"),
        (1, "b", "{}"),
        (0, "a", "{ }"),
        (0, "a", "{\"x\":1}"),
    ] {
        let call = json!({"id":id,"index":index,"function":{"name":"read","arguments":args}});
        data.push_str(&format!(
            "data: {{\"choices\":[{{\"delta\":{{\"tool_calls\":[{call}]}}}}]}}\n\n{STOP}"
        ));
    }
    data.push_str(DONE);
    for stream in [data.replace(STOP, ""), data] {
        let (_dir, mut writer, db) = store()?;
        send(
            &mut writer,
            false,
            Reply {
                width: 31,
                ..Reply::sse(stream.as_bytes())
            }
            .events(A, PROMPT),
        )?;
        let events = recorded(&db, A);
        let calls: Vec<_> = events
            .iter()
            .filter_map(|e| match e {
                ParsedEvent::ToolCall { call, .. } => Some(call),
                _ => None,
            })
            .collect();
        assert_eq!(calls.len(), 3);
        assert_eq!(calls[0].content_hash, calls[1].content_hash);
        assert_ne!(calls[0].content_hash, calls[2].content_hash);
        assert_eq!(calls[0].provider_id, calls[2].provider_id);
        assert!(
            matches!(response(&events), ParsedEvent::ResponseComplete { sections, .. } if sections.len() == 3)
        );
        writer.close()?;
    }
    Ok(())
}
