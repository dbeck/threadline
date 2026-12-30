#[path = "../../../tests/encoding.rs"]
mod encoding;
#[path = "openai/response.rs"]
mod response;

use std::fs;
use std::time::{Duration, UNIX_EPOCH};

use anyhow::Result;
use rusqlite::Connection;
use serde_json::{Value, json};
use tempfile::{TempDir, tempdir};
use threadline_capture::ExchangeCapture;
use threadline_store::conversation::{ParsedEvent, Request};
use threadline_store::{ConversationStore, verify};
use threadline_transport::events::{
    ContentHeaders, EventKind, Protocol, RequestHeaders, TransportEvent,
};
use uuid::Uuid;

const A: Uuid = Uuid::from_u128(0x01930000000070008000000000000001);
const B: Uuid = Uuid::from_u128(0x01930000000070008000000000000002);
const CONNECTION: Uuid = Uuid::from_u128(0x01930000000070008000000000000003);
const CHAT: &str = "/v1/chat/completions";
const TIME: i64 = 1_100_000;

fn event(exchange_id: Uuid, sequence: u64, kind: EventKind) -> TransportEvent {
    TransportEvent {
        exchange_id,
        sequence,
        observed_at: UNIX_EPOCH + Duration::from_micros(TIME as u64),
        kind,
    }
}

fn start(id: Uuid, path: &str, coding: &str) -> TransportEvent {
    event(
        id,
        0,
        EventKind::RequestStarted {
            protocol: Protocol::OpenAi,
            connection_id: CONNECTION,
            headers: RequestHeaders {
                session_headers: vec![],
                user_agent: Some("client".into()),
                sdk_fingerprint: Some("sdk".into()),
                retry_count: Some(2),
                anthropic_version: None,
                anthropic_beta: vec![],
            },
            method: "POST".parse().unwrap(),
            path: Some(path.into()),
            content_headers: ContentHeaders {
                content_type: Some("application/json".parse().unwrap()),
                content_encoding: vec![coding.parse().unwrap()],
                content_length: None,
            },
        },
    )
}

fn chunk(id: Uuid, sequence: u64, offset: usize, data: &[u8]) -> TransportEvent {
    event(
        id,
        sequence,
        EventKind::RequestChunk {
            offset: offset as u64,
            bytes: data.to_vec().into(),
        },
    )
}

fn complete(id: Uuid, sequence: u64, size: usize) -> TransportEvent {
    event(
        id,
        sequence,
        EventKind::RequestComplete { bytes: size as u64 },
    )
}

fn store() -> Result<(TempDir, ConversationStore, Connection)> {
    let dir = tempdir()?;
    let writer = ConversationStore::open(dir.path())?;
    let db = Connection::open(dir.path().join("store.db"))?;
    Ok((dir, writer, db))
}

fn inputs(db: &Connection, seq: i64) -> Vec<ParsedEvent> {
    let text: String = db
        .query_row(
            "SELECT inputs_json FROM parsed_change WHERE change_seq=?1",
            [seq],
            |r| r.get(0),
        )
        .unwrap();
    serde_json::from_str(&text).unwrap()
}

fn request(db: &Connection, seq: i64) -> Box<Request> {
    let ParsedEvent::RequestComplete {
        request: Some(request),
        complete: true,
        ..
    } = inputs(db, seq).remove(0)
    else {
        panic!("missing request at {seq}");
    };
    request
}

fn count(db: &Connection, table: &str) -> i64 {
    db.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
        .unwrap()
}

fn blob(dir: &TempDir, db: &Connection, hash: &str) -> String {
    let path: String = db
        .query_row("SELECT path FROM blob WHERE hash=?1", [hash], |r| r.get(0))
        .unwrap();
    fs::read_to_string(dir.path().join("blobs").join(path)).unwrap()
}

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
