mod common;
#[path = "../../../tests/encoding.rs"]
mod encoding;
#[path = "openai/inline_thinking.rs"]
mod inline_thinking;
#[path = "openai/response.rs"]
mod response;

use std::time::{Duration, UNIX_EPOCH};

use anyhow::Result;
use common::*;
use rusqlite::Connection;
use serde_json::{Value, json};
use tempfile::TempDir;
use threadline_capture::ExchangeCapture;
use threadline_store::conversation::ParsedEvent;
use threadline_store::{ConversationStore, verify};
use threadline_transport::events::{EventKind, Protocol, TransportEvent};
use uuid::Uuid;

const B: Uuid = Uuid::from_u128(0x01930000000070008000000000000002);

#[test]
fn parsed_only_keeps_ordered_history_and_scoped_sanitized_content() -> Result<()> {
    let (dir, mut writer, db) = store()?;
    let tools = json!([{"type":"function","function":{"name":"bash"}}]);
    let output = "e\u{301}\r\n<think>output</think>  \n";
    let body = json!({
        "model":"asked", "prompt_cache_key":"session", "prompt_cache_retention":"1h",
        "tools":tools, "temperature":0, "stream":true, "vendor":{"nested":[42]},
        "mcp_servers":[{"name":"docs","authorization_token":"secret-mcp-token"}],
        "messages":[
            {"role":"system","content":"sys\r\nprompt   "},
            {"role":"user","content":[{"type":"text","text":"list","hint":{"x":1}},{"type":"text","text":"e\u{301}"}],"label":"first"},
            {"role":"user","content":"list\né"},
            {"role":"assistant","content":"`<think>quoted</think>`<think>reason</think>answer  "},
            {"role":"assistant","content":null,"tool_calls":[
                {"id":"c1","index":7,"type":"function","vendor":{"v":1},"function":{
                    "name":"bash","arguments":"{ \"z\":1, \"a\":2 }","hint":[1,2]
                }},
                {"id":"c2","function":{"name":"read","arguments":"{\"path\":"}}
            ]},
            {"role":"tool","tool_call_id":"c1","content":output},
            {"role":"tool","tool_call_id":"c2","content":"ok"}
        ]
    }).to_string();
    let mut parser = ExchangeCapture::new(&mut writer);
    assert_eq!(parser.apply(&start(A, CHAT, "identity"))?.0, Some(1));
    assert_eq!(
        parser.apply(&chunk(A, 1, 0, body.as_bytes()))?,
        (None, vec![])
    );
    let (seq, events) = parser.apply(&complete(A, 2, body.len()))?;
    assert_eq!(seq, Some(2));
    assert!(!events.is_empty());
    writer.close()?;

    assert_eq!(count(&db, "event"), 0);
    assert_eq!(count(&db, "capture_issue"), 0);
    assert_eq!(count(&db, "parsed_change"), 2);
    let read = |hash: &str| blob(&dir, &db, hash);
    let json_blob = |hash: &Option<String>| {
        serde_json::from_str::<Value>(&read(hash.as_ref().unwrap())).unwrap()
    };
    let req = request(&db, 2);
    assert_eq!(req.model.as_deref(), Some("asked"));
    assert_eq!(req.cache_retention.as_deref(), Some("1h"));
    assert_eq!(json_blob(&req.tools), tools);
    assert_eq!(req.tools_bytes, Some(tools.to_string().len() as i64));
    assert_eq!(
        json_blob(&req.params),
        json!({
            "temperature":0, "stream":true, "vendor":{"nested":[42]},
            "mcp_servers":[{"name":"docs","authorization_token":"[REDACTED]"}]
        })
    );
    assert!(req.extra_hash.is_none());
    let messages = &req.messages;
    assert_eq!(messages.len(), 7);
    assert_eq!(read(&messages[0].content_hash), "sys\nprompt");
    assert_eq!(messages[1].content_hash, messages[2].content_hash);
    assert_eq!(read(&messages[1].content_hash), "list\né");
    assert_eq!(
        json_blob(&messages[1].extra_hash),
        json!({"label":"first","content":[{"hint":{"x":1}},{}]})
    );
    let runs: Vec<_> = messages[3]
        .runs
        .iter()
        .map(|run| (run.inline, read(&run.content_hash)))
        .collect();
    assert_eq!(
        runs,
        [
            (false, "`<think>quoted</think>`".into()),
            (true, "reason".into()),
            (false, "answer".into())
        ]
    );
    let calls = &messages[4].calls;
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].provider_id, "c1");
    assert_eq!(calls[0].provider_type.as_deref(), Some("function"));
    assert_eq!(calls[0].index, 7);
    assert_eq!(read(&calls[0].content_hash), "bash\n{\"a\":2,\"z\":1}");
    assert_eq!(
        json_blob(&calls[0].extra_hash),
        json!({"vendor":{"v":1},"function":{"hint":[1,2]}})
    );
    assert_eq!(calls[1].index, 1);
    assert_eq!(read(&calls[1].content_hash), "read\n{\"path\":");
    assert_eq!(messages[5].tool_call_id.as_deref(), Some("c1"));
    assert_eq!(read(&messages[5].content_hash), output);
    assert_eq!(messages[5].runs.len(), 1);
    assert!(!messages[5].runs[0].inline);
    assert!(messages[5].blocks.is_empty());
    let linked: i64 = db.query_row(
        "SELECT count(*) FROM step result
         JOIN step call ON result.parent_id=call.step_id
         WHERE result.content_hash=?1 AND call.content_hash=?2",
        [&messages[5].content_hash, &calls[0].content_hash],
        |r| r.get(0),
    )?;
    assert_eq!(linked, 1);
    for hash in db
        .prepare("SELECT hash FROM blob")?
        .query_map([], |r| r.get::<_, String>(0))?
    {
        let value = read(&hash?);
        assert!(!value.contains("secret-mcp-token"));
        assert!(!value.contains("\"messages\""));
    }
    assert!(verify(dir.path())?.problems.is_empty());
    Ok(())
}

#[test]
fn interleaved_uploads_follow_receiver_order_and_resolve_identity_in_the_writer() -> Result<()> {
    let (dir, mut writer, db) = store()?;
    let a = br#"{"prompt_cache_key":"fallback","messages":[{"role":"user","content":"first"}]}"#;
    let compressed = encoding::encode("gzip", a);
    let b = br#"{"prompt_cache_key":"ignored","messages":[{"role":"user","content":"second"}]}"#;
    let mut second = start(B, CHAT, "identity");
    let EventKind::RequestStarted { headers, .. } = &mut second.kind else {
        unreachable!()
    };
    headers.session_headers = vec![
        ("x-session-id", "lower".into()),
        ("session_id", "preferred".into()),
    ];
    let mut parser = ExchangeCapture::new(&mut writer);
    parser.apply(&start(A, CHAT, "gzip"))?;
    parser.apply(&chunk(A, 1, 0, &compressed[..7]))?;
    parser.apply(&second)?;
    parser.apply(&chunk(B, 1, 0, &b[..13]))?;
    parser.apply(&chunk(A, 2, 7, &compressed[7..]))?;
    parser.apply(&chunk(B, 2, 13, &b[13..]))?;
    parser.apply(&complete(B, 3, b.len()))?;
    parser.apply(&complete(A, 3, compressed.len()))?;
    writer.close()?;

    let order = db
        .prepare("SELECT source_key FROM parsed_change ORDER BY change_seq")?
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    assert_eq!(
        order,
        [(A, 0), (B, 0), (B, 3), (A, 3)].map(|(id, seq)| format!("{id}:{seq:020}"))
    );
    let ParsedEvent::ExchangeStarted {
        ts_us,
        connection_id,
        method,
        path,
        protocol,
        identity: Some(identity),
        user_agent,
        sdk_fingerprint,
        retry_count,
        ..
    } = inputs(&db, 2).remove(0)
    else {
        panic!()
    };
    assert_eq!(ts_us, TIME);
    assert_eq!(connection_id, Some(CONNECTION.to_string()));
    assert_eq!(method, "POST");
    assert_eq!(path.as_deref(), Some(CHAT));
    assert_eq!(protocol, "openai");
    assert_eq!(identity.harness_id, "preferred");
    assert_eq!(user_agent.as_deref(), Some("client"));
    assert_eq!(sdk_fingerprint.as_deref(), Some("sdk"));
    assert_eq!(retry_count, Some(2));
    for (seq, size, text, id, source) in [
        (3, b.len(), "second", "preferred", "session_id"),
        (4, compressed.len(), "first", "fallback", "prompt_cache_key"),
    ] {
        let ParsedEvent::RequestComplete {
            ts_us,
            complete: true,
            body_bytes,
            identity: Some(identity),
            request: Some(req),
        } = inputs(&db, seq).remove(0)
        else {
            panic!()
        };
        assert_eq!(ts_us, TIME);
        assert_eq!(body_bytes, size as i64);
        assert_eq!(identity.harness_id, id);
        assert_eq!(identity.source, source);
        assert!(req.params.is_none());
        assert!(req.extra_hash.is_none());
        assert_eq!(blob(&dir, &db, &req.messages[0].content_hash), text);
    }
    assert_eq!(count(&db, "session"), 2);
    assert_eq!(count(&db, "turn"), 2);
    assert_eq!(count(&db, "event"), 0);
    Ok(())
}

#[test]
fn markers_apply_only_to_plain_text_and_opaque_parts_keep_their_bytes() -> Result<()> {
    let (dir, mut writer, db) = store()?;
    let parts = r#"[ {"type":"text","text":"<think>x</think>"}, {"type":"image_url","image_url":{"url":"x"}} ]"#;
    let body = format!(
        r#"{{"messages":[
        {{"role":"user","content":"[SUGGESTION MODE: next]"}},
        {{"role":"assistant","content":{parts}}},
        {{"role":"user","content":"<conversation>history</conversation>\n<summary>short</summary>"}},
        {{"role":"user","content":"quote `<summary>not a block</summary>` <think>not reasoning</think>"}}
    ]}}"#
    );
    let mut parser = ExchangeCapture::new(&mut writer);
    parser.apply(&start(A, CHAT, "identity"))?;
    parser.apply(&chunk(A, 1, 0, body.as_bytes()))?;
    parser.apply(&complete(A, 2, body.len()))?;
    writer.close()?;

    let messages = request(&db, 2).messages;
    assert!(messages[0].side_turn);
    assert_eq!(blob(&dir, &db, &messages[1].content_hash), parts);
    assert_eq!(messages[1].runs.len(), 1);
    assert!(!messages[1].runs[0].inline);
    assert!(messages[2].compaction_turn);
    let blocks: Vec<_> = messages[2]
        .blocks
        .iter()
        .map(|b| (b.kind.as_str(), blob(&dir, &db, &b.content_hash)))
        .collect();
    assert_eq!(
        blocks,
        [
            ("Conversation", "history".into()),
            ("Summary", "short".into())
        ]
    );
    assert!(messages[3].blocks.is_empty());
    assert!(!messages[3].runs[0].inline);
    Ok(())
}

/// Sends three prompts, each with the history before it, and returns the steps.
fn growing_history(first: &Value, replayed: &Value) -> Result<Vec<String>> {
    let history = [
        json!({"role":"user","content":"one"}),
        json!({"role":"assistant","content":replayed}),
        json!({"role":"user","content":"two"}),
        json!({"role":"assistant","content":"answer"}),
        json!({"role":"user","content":"three"}),
    ];
    let (dir, mut writer, db) = store()?;
    for (index, (length, message)) in [
        (1, json!({"reasoning":"hidden","content":first})),
        (3, json!({"content":"answer"})),
        (5, json!({"content":"last"})),
    ]
    .into_iter()
    .enumerate()
    {
        let id = Uuid::from_u128(A.as_u128() + 16 + index as u128);
        let body = json!({"messages":history[..length]}).to_string();
        let reply = json!({"choices":[{"finish_reason":"stop","message":message}]}).to_string();
        let events = Reply::json(reply.as_bytes()).events(id, body.as_bytes());
        send(&mut writer, false, events)?;
    }
    writer.close()?;
    assert_eq!(count(&db, "session"), 1, "{first} {replayed}");
    assert_eq!(count(&db, "turn WHERE status='completed'"), 3);
    assert_eq!(count(&db, "step WHERE bytes=0"), 0);
    assert_eq!(count(&db, "capture_issue"), 0);
    assert!(verify(dir.path())?.problems.is_empty());
    let mut steps =
        db.prepare("SELECT kind FROM step WHERE kind != 'UserContext' ORDER BY rowid")?;
    let steps = steps.query_map([], |row| row.get(0))?;
    Ok(steps.collect::<rusqlite::Result<_>>()?)
}

#[test]
fn empty_answers_leave_no_steps_and_do_not_stop_matching() -> Result<()> {
    let tags = json!("<think></think>");
    let part = json!({"type":"text","text":"<think></think>"});
    let spaced = json!("<think>\n\n</think>\n\n");
    for (first, replayed) in [
        (&tags, &tags),
        (&tags, &json!("<think></think>\n")),
        (&tags, &json!("<think>\n</think>")),
        (&tags, &json!(" <think></think> <think></think> ")),
        (&tags, &json!([part, part])),
        (&tags, &json!("")),
        (&json!(" \n"), &json!(" \n")),
        (&spaced, &spaced),
    ] {
        assert_eq!(
            growing_history(first, replayed)?,
            [
                "UserMessage",
                "Thinking",
                "UserMessage",
                "Prose",
                "UserMessage",
                "Prose"
            ],
            "{first} {replayed}"
        );
    }
    Ok(())
}

#[test]
fn an_answer_matches_without_its_empty_thinking() -> Result<()> {
    let answer = json!("<think>\n\n</think>\n\nhello");
    for replayed in [&answer, &json!("\n\nhello")] {
        assert_eq!(
            growing_history(&answer, replayed)?,
            [
                "UserMessage",
                "Thinking",
                "Prose",
                "UserMessage",
                "Prose",
                "UserMessage",
                "Prose"
            ],
            "{replayed}"
        );
    }
    Ok(())
}

#[test]
fn empty_answers_keep_their_extra_fields() -> Result<()> {
    let (dir, mut writer, db) = store()?;
    let body = json!({"messages":[
        {"role":"user","content":"one"},
        {"role":"assistant","content":"","refusal":"no","reasoning_content":"why"},
        {"role":"assistant","content":[{"type":"text","text":"<think></think>","vendor":{"v":1}}]},
        {"role":"user","content":"two"}
    ]})
    .to_string();
    let reply = json!({"choices":[{"finish_reason":"stop","message":{
        "reasoning":"hidden","content":""
    }}]})
    .to_string();
    send(
        &mut writer,
        false,
        Reply::json(reply.as_bytes()).events(A, body.as_bytes()),
    )?;
    let extra = |hash: &Option<String>| -> Value {
        serde_json::from_str(&blob(&dir, &db, hash.as_ref().unwrap())).unwrap()
    };
    let messages = request(&db, 2).messages;
    assert_eq!(
        extra(&messages[1].extra_hash),
        json!({"refusal":"no","reasoning_content":"why"})
    );
    assert_eq!(
        extra(&messages[2].extra_hash),
        json!({"content":[{"vendor":{"v":1}}]})
    );
    assert_eq!(count(&db, "step WHERE kind='UserMessage'"), 2);
    assert_eq!(
        count(&db, "step WHERE kind IN ('Prose','InlineThinking')"),
        0
    );

    let blank = br#"data: {"choices":[{"delta":{"content":"\n","style":1}}]}

data: {"choices":[{"delta":{"content":"\n","style":2,"tool_calls":[
data: {"id":"c1","function":{"name":"read","arguments":"{}"}}]}}]}

data: [DONE]

"#;
    send(
        &mut writer,
        false,
        Reply::sse(blank).events(B, body.as_bytes()),
    )?;
    let Some(ParsedEvent::ResponseComplete {
        extra_hash,
        sections,
        ..
    }) = recorded(&db, B)
        .into_iter()
        .find(|event| matches!(event, ParsedEvent::ResponseComplete { .. }))
    else {
        panic!()
    };
    let kinds: Vec<_> = sections.iter().map(|section| &section.kind).collect();
    assert_eq!(kinds, ["ToolCall"]);
    assert_eq!(
        extra(&extra_hash),
        json!([
            {"choices":[{"message":{"style":1}}]},
            {"choices":[{"message":{"style":2}}]}
        ])
    );
    writer.close()
}

#[test]
fn invalid_uploads_keep_one_bounded_issue_and_no_partial_content() -> Result<()> {
    let mut truncated = encoding::encode(
        "gzip",
        br#"{"messages":[{"role":"user","content":"secret"}]}"#,
    );
    truncated.pop();
    for (coding, body) in [
        ("identity", br#"{"messages":"secret""#.as_slice()),
        ("identity", br#"{"messages":[]}"#),
        (
            "identity",
            br#"{"messages":[{"role":"user","content":"secret"},{"role":"tool","content":"bad"}]}"#,
        ),
        (
            "identity",
            br#"{"messages":[{"role":"user","content":42}]}"#,
        ),
        (
            "identity",
            br#"{"messages":[{"role":"assistant","tool_calls":[{"id":"bad"}]}]}"#,
        ),
        ("identity", br#"{"input":"secret"}"#),
        ("unsupported-secret", b"secret"),
        ("gzip", b"invalid encoding secret invalid encoding"),
        ("gzip", truncated.as_slice()),
    ] {
        let (_dir, mut writer, db) = store()?;
        let mut parser = ExchangeCapture::new(&mut writer);
        parser.apply(&start(A, CHAT, coding))?;
        let offset = body.len() / 2;
        parser.apply(&chunk(A, 1, 0, &body[..offset]))?;
        parser.apply(&chunk(A, 2, offset, &body[offset..]))?;
        let (seq, _) = parser.apply(&complete(A, 3, body.len()))?;
        writer.close()?;
        let completion = inputs(&db, seq.unwrap());
        assert!(matches!(
            completion[0],
            ParsedEvent::RequestComplete { complete: true, request: None, body_bytes, .. }
                if body_bytes == body.len() as i64
        ));
        if coding == "identity" || body == truncated {
            assert!(matches!(
                completion.as_slice(),
                [_, ParsedEvent::CaptureIssue { .. }]
            ));
        } else {
            assert_eq!(completion.len(), 1);
        }
        assert_eq!(count(&db, "capture_issue"), 1);
        let detail: String = db.query_row(
            "SELECT detail FROM capture_issue
             WHERE kind='unparsed' AND stage='request' AND ts_us=?1",
            [TIME],
            |r| r.get(0),
        )?;
        assert!(detail.len() <= 512 && !detail.contains("secret"));
        for table in ["event", "blob", "session", "turn", "step"] {
            assert_eq!(count(&db, table), 0, "{table}");
        }
    }
    Ok(())
}

#[test]
fn token_counting_keeps_metadata_even_with_an_unsupported_encoding() -> Result<()> {
    let body = br#"{"messages":[{"role":"user","content":"hi"}]}"#;
    for raw in [false, true] {
        let (_dir, mut writer, db) = store()?;
        let parser = ExchangeCapture::new(&mut writer);
        let mut parser = if raw { parser.with_raw() } else { parser };
        for event in [
            start(A, "/v1/messages/count_tokens?secret", "unknown"),
            chunk(A, 1, 0, body),
            complete(A, 2, body.len()),
        ] {
            assert!(parser.apply(&event)?.1.is_empty());
        }
        writer.close()?;
        assert_eq!(count(&db, "event"), if raw { 3 } else { 0 });
        assert_eq!(count(&db, "blob"), i64::from(raw));
        assert_eq!(count(&db, "parsed_change"), 2);
        assert!(
            matches!(&inputs(&db, 1)[0], ParsedEvent::ExchangeStarted { path: Some(path), .. } if path == "/v1/messages/count_tokens")
        );
        assert!(
            matches!(&inputs(&db, 2)[0], ParsedEvent::RequestComplete { complete: true, request: None, body_bytes, .. } if *body_bytes == body.len() as i64)
        );
        for table in ["capture_issue", "session", "turn", "step"] {
            assert_eq!(count(&db, table), 0);
        }
    }
    Ok(())
}

#[test]
fn optional_raw_writes_keep_original_bytes_and_share_the_parsed_source() -> Result<()> {
    let (dir, mut writer, db) = store()?;
    let body = r#"{"messages":[{"role":"user","content":"hi"}],"mcp_servers":[{"authorization_token":"secret"}]}"#;
    let mut parser = ExchangeCapture::new(&mut writer).with_raw();
    parser.apply(&start(A, CHAT, "identity"))?;
    assert_eq!(
        parser.apply(&chunk(A, 1, 0, body.as_bytes()))?,
        (None, vec![])
    );
    let mut last = complete(A, 2, body.len());
    last.observed_at += Duration::from_micros(100);
    assert_eq!(parser.apply(&last)?.0, Some(2));
    assert!(
        matches!(inputs(&db, 2)[0], ParsedEvent::RequestComplete { ts_us, .. } if ts_us == TIME + 100)
    );
    writer.close()?;
    assert_eq!(count(&db, "event"), 3);
    assert_eq!(count(&db, "parsed_change"), 2);
    let matched: i64 = db.query_row(
        "SELECT count(*) FROM event e JOIN parsed_change c ON e.event_id=c.source_key
         WHERE e.ts_us=json_extract(c.inputs_json,'$[0].ts_us')",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(matched, 2);
    let chunk: String = db.query_row(
        "SELECT json_extract(blobs,'$.chunk') FROM event WHERE type='raw_request_chunk'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(blob(&dir, &db, &chunk), body);
    let params = request(&db, 2).params.unwrap();
    assert_eq!(
        blob(&dir, &db, &params),
        r#"{"mcp_servers":[{"authorization_token":"[REDACTED]"}]}"#
    );
    Ok(())
}

#[test]
fn raw_insert_failure_rolls_back_parsed_evidence_and_stops_the_writer() -> Result<()> {
    let (_dir, mut writer, db) = store()?;
    db.execute_batch(
        "CREATE TRIGGER fail BEFORE INSERT ON event WHEN NEW.type='raw_request_complete'
        BEGIN SELECT RAISE(ABORT,'raw write failed'); END;",
    )?;
    let body = br#"{"messages":[{"role":"user","content":"hi"}]}"#;
    let mut parser = ExchangeCapture::new(&mut writer).with_raw();
    parser.apply(&start(A, CHAT, "identity"))?;
    parser.apply(&chunk(A, 1, 0, body))?;
    let error = parser.apply(&complete(A, 2, body.len())).unwrap_err();
    assert!(error.to_string().contains("raw write failed"));
    assert!(parser.apply(&start(B, CHAT, "identity")).is_err());
    assert_eq!(count(&db, "event"), 2);
    assert_eq!(count(&db, "parsed_change"), 1);
    assert_eq!(count(&db, "turn"), 0);
    assert_eq!(count(&db, "step"), 0);
    Ok(())
}
