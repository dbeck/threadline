#[allow(dead_code)]
mod common;

use std::sync::mpsc::Receiver;

use anyhow::Result;
use common::*;
use flate2::{Compression, write::GzEncoder};
use serde_json::{Value, json};
use std::io::Write;
use threadline_capture::ExchangeCapture;
use threadline_capture::events::{EventBus, ExchangeEvent};
use threadline_transport::events::{BodySummary, EventKind, Failure, Protocol, TransportEvent};

fn received(events: &Receiver<ExchangeEvent>) -> Vec<Value> {
    events
        .try_iter()
        .map(|event| serde_json::to_value(event).unwrap())
        .collect()
}

/// What a script receives for the events of one or more exchanges. The stored
/// rows must be the same as without a script.
fn observe(raw: bool, events: impl Fn() -> Vec<TransportEvent>) -> Result<Vec<Value>> {
    let (_plain, mut writer, expected) = store()?;
    send(&mut writer, raw, events())?;
    let (_dir, mut writer, db) = store()?;
    let mut bus = EventBus::default();
    let receiver = bus.subscribe();
    let capture = ExchangeCapture::new(&mut writer).with_events(bus);
    let mut capture = if raw { capture.with_raw() } else { capture };
    for event in events() {
        capture.apply(&event)?;
    }
    for sql in [
        "SELECT group_concat(inputs_json) FROM parsed_change",
        "SELECT coalesce(group_concat(hash), '') FROM (SELECT hash FROM blob ORDER BY hash)",
    ] {
        let read = |db: &rusqlite::Connection| db.query_row(sql, [], |r| r.get::<_, String>(0));
        assert_eq!(read(&db)?, read(&expected)?);
    }
    Ok(received(&receiver))
}

fn types(events: &[Value]) -> Vec<&str> {
    events.iter().map(|e| e["type"].as_str().unwrap()).collect()
}

fn of<'a>(events: &'a [Value], kind: &str) -> Vec<&'a Value> {
    events.iter().filter(|e| e["type"] == kind).collect()
}

fn one<'a>(events: &'a [Value], kind: &str) -> &'a Value {
    let found = of(events, kind);
    assert_eq!(found.len(), 1, "{kind} in {:?}", types(events));
    found[0]
}

fn raw(event: &Value) -> Vec<u8> {
    serde_json::from_value(event["raw"].clone()).unwrap()
}

/// Stream, piece and assembled text of every chunk with text.
fn pieces(events: &[Value]) -> Vec<(&str, &str, &str)> {
    of(events, "response_chunk")
        .into_iter()
        .filter(|e| e["stream"] != "Raw")
        .map(|e| {
            let text = |name: &str| e[name].as_str().unwrap();
            (text("stream"), text("piece"), text("assembled"))
        })
        .collect()
}

fn sse(frames: &[Value]) -> String {
    frames.iter().map(|f| format!("data: {f}\n\n")).collect()
}

fn gzip(bytes: &[u8]) -> Vec<u8> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
    encoder.write_all(bytes).unwrap();
    encoder.finish().unwrap()
}

const REQUEST: &[u8] = br#"{"messages":[{"role":"user","content":"hi"}]}"#;

fn openai_stream() -> String {
    let delta =
        |delta: Value| json!({"id":"r","created":7,"model":"m","choices":[{"delta":delta}]});
    let call = |index: i64, id: &str, arguments: &str| json!({"index":index,"id":id,"function":{"name":format!("f{index}"),"arguments":arguments}});
    let more =
        |index: i64, arguments: &str| json!({"index":index,"function":{"arguments":arguments}});
    sse(&[
        delta(json!({"role":"assistant"})),
        delta(json!({"reasoning_content":"plan \r\n"})),
        delta(json!({"content":"<think>inner </think>one "})),
        delta(json!({"content":"two \r\n "})),
        delta(json!({"tool_calls":[call(0, "a", "{\"z\": 1,"), call(1, "b", "")]})),
        delta(json!({"tool_calls":[more(1, "{}"), more(0, " \"a\": 2 }")]})),
        json!({"choices":[{"delta":{},"finish_reason":"tool_calls"}],
            "usage":{"prompt_tokens":5,"completion_tokens":3,"total_tokens":8,"new_count":1}}),
    ]) + ": comment\n\ndata: [DONE]\n\n"
}

fn anthropic_stream() -> String {
    let start = |index: i64, block: Value| json!({"type":"content_block_start","index":index,"content_block":block});
    let delta = |index: i64, delta: Value| json!({"type":"content_block_delta","index":index,"delta":delta});
    let stop = |index: i64| json!({"type":"content_block_stop","index":index});
    sse(&[
        json!({"type":"message_start","message":{"id":"r","role":"assistant","model":"m","content":[]}}),
        start(0, json!({"type":"thinking","thinking":""})),
        delta(0, json!({"type":"thinking_delta","thinking":"plan \r\n"})),
        stop(0),
        start(1, json!({"type":"text","text":""})),
        delta(
            1,
            json!({"type":"text_delta","text":"<think>inner </think>one "}),
        ),
        delta(1, json!({"type":"text_delta","text":"two \r\n "})),
        stop(1),
        start(
            2,
            json!({"type":"tool_use","id":"a","name":"f0","input":{}}),
        ),
        start(
            3,
            json!({"type":"tool_use","id":"b","name":"f1","input":{}}),
        ),
        delta(
            2,
            json!({"type":"input_json_delta","partial_json":"{\"z\": 1,"}),
        ),
        delta(3, json!({"type":"input_json_delta","partial_json":"{}"})),
        delta(
            2,
            json!({"type":"input_json_delta","partial_json":" \"a\": 2 }"}),
        ),
        stop(2),
        stop(3),
        start(
            4,
            json!({"type":"server_tool_use","id":"s","name":"web_search","input":{"q":1}}),
        ),
        stop(4),
        json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"input_tokens":5,"output_tokens":3}}),
        json!({"type":"message_stop"}),
    ])
}

fn reply(protocol: Protocol, body: &[u8]) -> Reply<'_> {
    Reply {
        protocol,
        ..Reply::sse(body)
    }
}

#[test]
fn a_stream_keeps_the_text_of_the_provider_for_both_protocols() -> Result<()> {
    for (protocol, body) in [
        (Protocol::OpenAi, openai_stream()),
        (Protocol::Anthropic, anthropic_stream()),
    ] {
        let events = observe(false, || {
            reply(protocol, body.as_bytes()).events(A, REQUEST)
        })?;
        assert_eq!(
            pieces(&events),
            [
                ("Thinking", "plan \r\n", "plan \r\n"),
                ("InlineThinking", "inner ", "inner "),
                ("Prose", "one ", "one "),
                ("Prose", "two \r\n ", "one two \r\n "),
                ("ToolCall", "{\"z\": 1,", "{\"z\": 1,"),
                ("ToolCall", "{}", "{}"),
                ("ToolCall", " \"a\": 2 }", "{\"z\": 1, \"a\": 2 }"),
            ]
        );
        let calls: Vec<_> = of(&events, "tool_call")
            .iter()
            .map(|e| json!([e["id"], e["name"], e["arguments"], e["response_id"]]))
            .collect();
        assert_eq!(
            calls,
            [
                json!(["a", "f0", "{\"z\": 1, \"a\": 2 }", "r"]),
                json!(["b", "f1", "{}", "r"])
            ]
        );
        let complete = one(&events, "response_complete");
        for (name, value) in [
            ("content", json!("one two \r\n ")),
            ("thinking", json!("plan \r\ninner ")),
            (
                "finish_reason",
                json!(if protocol == Protocol::OpenAi {
                    "tool_calls"
                } else {
                    "tool_use"
                }),
            ),
            ("served_model", json!("m")),
            ("prompt_tokens", json!(5)),
            ("total_tokens", json!(8)),
            ("cached_tokens", Value::Null),
            ("outcome", json!("complete")),
            ("res_bytes", json!(body.len())),
        ] {
            assert_eq!(complete[name], value, "{name}");
        }
        assert!(complete.get("extra_hash").is_none());
        assert_eq!(
            types(&events)[events.len() - 4..],
            [
                "tool_call",
                "tool_call",
                "response_complete",
                "exchange_finished"
            ]
        );
    }
    Ok(())
}

#[test]
fn a_finished_anthropic_block_follows_its_last_frame() -> Result<()> {
    let body = anthropic_stream();
    let events = observe(false, || {
        reply(Protocol::Anthropic, body.as_bytes()).events(A, REQUEST)
    })?;
    let blocks: Vec<_> = of(&events, "response_block")
        .iter()
        .map(|e| {
            json!([
                e["ordinal"],
                e["index"],
                e["kind"],
                e["content"],
                e["id"],
                e["name"]
            ])
        })
        .collect();
    assert_eq!(
        blocks,
        [
            json!([0, 0, "Thinking", "plan \r\n", null, null]),
            json!([1, 1, "InlineThinking", "inner ", null, null]),
            json!([2, 1, "Prose", "one two \r\n ", null, null]),
            json!([3, 2, "ToolCall", "{\"z\": 1, \"a\": 2 }", "a", "f0"]),
            json!([4, 3, "ToolCall", "{}", "b", "f1"]),
            json!([
                5,
                4,
                "ProviderToolCall",
                "{\"id\":\"s\",\"input\":{\"q\":1},\"name\":\"web_search\",\"type\":\"server_tool_use\"}",
                "s",
                "web_search"
            ]),
        ]
    );
    for (index, event) in events.iter().enumerate() {
        if event["type"] == "response_block" && events[index - 1]["type"] != "response_block" {
            assert!(String::from_utf8(raw(&events[index - 1]))?.contains("content_block_stop"));
        }
    }
    Ok(())
}

#[test]
fn openai_frames_match_the_body_however_it_is_split_or_compressed() -> Result<()> {
    check_frames(Protocol::OpenAi, &openai_stream())
}

#[test]
fn anthropic_frames_match_the_body_however_it_is_split_or_compressed() -> Result<()> {
    check_frames(Protocol::Anthropic, &anthropic_stream())
}

fn check_frames(protocol: Protocol, body: &str) -> Result<()> {
    for line_end in ["\n", "\r\n", "\r"] {
        let body = body.replace('\n', line_end);
        let whole = observe(false, || {
            reply(protocol, body.as_bytes()).events(A, REQUEST)
        })?;
        let frames: Vec<_> = of(&whole, "response_frame").into_iter().map(raw).collect();
        assert_eq!(frames.concat(), body.as_bytes());
        let end = line_end.repeat(2);
        assert!(frames.iter().all(|f| f.ends_with(end.as_bytes())));
        assert_eq!(frames.len(), body.matches(&end).count());
        for (index, event) in whole.iter().enumerate() {
            if event["type"] == "response_chunk" {
                let frame = whole[..index]
                    .iter()
                    .rfind(|e| e["type"] == "response_frame");
                assert_eq!(event["raw"], frame.unwrap()["raw"]);
            }
        }
        let compressed = gzip(body.as_bytes());
        for (bytes, coding, width) in [
            (body.as_bytes(), "identity", 1),
            (body.as_bytes(), "identity", 7),
            (&compressed, "gzip", usize::MAX),
            (&compressed, "gzip", 1),
        ] {
            let split = Reply {
                coding,
                width,
                ..reply(protocol, bytes)
            };
            let events = observe(false, || split.events(A, REQUEST))?;
            assert_eq!(pieces(&events), pieces(&whole));
            assert_eq!(of(&events, "response_block"), of(&whole, "response_block"));
            let split: Vec<_> = of(&events, "response_frame").into_iter().map(raw).collect();
            assert_eq!(split, frames);
        }
    }
    Ok(())
}

#[test]
fn leaving_before_the_end_gives_no_response_complete() -> Result<()> {
    for (protocol, body, last) in [
        (Protocol::OpenAi, openai_stream(), "data: [DONE]\n\n"),
        (
            Protocol::Anthropic,
            anthropic_stream(),
            "data: {\"type\":\"message_stop\"}\n\n",
        ),
    ] {
        let cut = body.strip_suffix(last).unwrap();
        for (body, count) in [(cut, 0), (&*body, 1)] {
            let left = Reply {
                failed: true,
                ..reply(protocol, body.as_bytes())
            };
            let events = observe(false, || left.events(A, REQUEST))?;
            let complete = of(&events, "response_complete");
            assert_eq!(complete.len(), count);
            assert!(complete.iter().all(|e| e["outcome"] == "complete"));
            assert_eq!(of(&events, "tool_call").len(), 2);
            // The provider answered, so the proxy did not fail the request.
            assert!(of(&events, "upstream_failed").is_empty());
            assert_eq!(types(&events).last(), Some(&"exchange_finished"));
        }
    }
    Ok(())
}

#[test]
fn text_held_back_as_a_possible_tag_is_sent_when_the_client_leaves() -> Result<()> {
    let openai = sse(&[json!({"choices":[{"delta":{"content":"part <thi"}}]})]);
    let anthropic = sse(&[
        json!({"type":"message_start","message":{"role":"assistant","content":[]}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":"part"}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":" <thi"}}),
    ]);
    for (protocol, body, blocks) in [
        (Protocol::OpenAi, openai, 0),
        (Protocol::Anthropic, anthropic, 1),
    ] {
        let left = Reply {
            failed: true,
            ..reply(protocol, body.as_bytes())
        };
        let events = observe(false, || left.events(A, REQUEST))?;
        assert_eq!(pieces(&events).last().unwrap().2, "part <thi");
        let found = of(&events, "response_block");
        assert_eq!(found.len(), blocks);
        assert!(found.iter().all(|e| e["content"] == "part <thi"));
    }
    Ok(())
}

#[test]
fn a_whole_body_is_one_frame_after_its_calls() -> Result<()> {
    let openai = json!({"id":"r","model":"m","choices":[{"finish_reason":"tool_calls","message":{
        "content":"<think>plan </think>answer ","tool_calls":[
            {"id":"a","function":{"name":"f","arguments":"{\"z\": 1, \"a\": 2}"}}]}}]});
    let anthropic = json!({"type":"message","role":"assistant","id":"r","model":"m",
        "stop_reason":"tool_use","content":[
            {"type":"text","text":"<think>plan </think>answer "},
            {"type":"tool_use","id":"a","name":"f","input":{"a":2}}]});
    for (protocol, body, arguments, blocks) in [
        (Protocol::OpenAi, openai, "{\"z\": 1, \"a\": 2}", 0),
        (Protocol::Anthropic, anthropic, "{\"a\":2}", 3),
    ] {
        let body = body.to_string();
        let compressed = gzip(body.as_bytes());
        for (bytes, coding) in [(body.as_bytes(), "identity"), (&compressed, "gzip")] {
            let whole = Reply {
                streaming: false,
                coding,
                ..reply(protocol, bytes)
            };
            let events = observe(false, || whole.events(A, REQUEST))?;
            let mut expected = vec![
                "exchange_started",
                "request_complete",
                "request_sent",
                "upstream_responded",
            ];
            expected.extend(vec!["response_block"; blocks]);
            expected.extend([
                "tool_call",
                "response_frame",
                "response_chunk",
                "response_complete",
                "exchange_finished",
            ]);
            assert_eq!(types(&events), expected);
            assert_eq!(one(&events, "tool_call")["arguments"], arguments);
            assert_eq!(raw(one(&events, "response_frame")), body.as_bytes());
            let chunk = one(&events, "response_chunk");
            assert_eq!(chunk["stream"], "Raw");
            assert_eq!(chunk["piece"], body);
            assert_eq!(chunk["response_id"], "r");
            let complete = one(&events, "response_complete");
            assert_eq!(complete["content"], "answer ");
            assert_eq!(complete["thinking"], "plan ");
        }
    }
    Ok(())
}

/// An exchange outside conversations.
fn other(request: &[u8], coding: &str, done: bool, response: &[u8]) -> Vec<TransportEvent> {
    let mut events = vec![start(A, "/v1/models", coding)];
    for bytes in request.chunks(9) {
        events.push(chunk(A, events.len() as u64, 0, bytes));
    }
    if done {
        events.push(complete(A, events.len() as u64, request.len()));
    }
    events.push(headers(A, events.len() as u64, 200, false, "identity"));
    events.push(response_chunk(A, events.len() as u64, 0, response));
    let body = BodySummary {
        request_bytes: request.len() as u64,
        request_complete: done,
        response_bytes: response.len() as u64,
    };
    events.push(terminal(A, events.len() as u64, 200, body, false));
    events
}

#[test]
fn bodies_that_recording_does_not_read_reach_scripts() -> Result<()> {
    let events = observe(false, || {
        let mut events = other(b"", "identity", true, b"{\"data\":[]}");
        if let EventKind::RequestStarted { method, .. } = &mut events[0].kind {
            *method = "GET".parse().unwrap();
        }
        events
    })?;
    assert_eq!(
        types(&events),
        [
            "exchange_started",
            "request_complete",
            "request_sent",
            "upstream_responded",
            "response_frame",
            "response_chunk",
            "response_complete",
            "exchange_finished"
        ]
    );
    let request = one(&events, "request_complete");
    assert_eq!(request["body"], "");
    assert_eq!(request["body_issue"], Value::Null);
    assert_eq!(one(&events, "response_chunk")["piece"], "{\"data\":[]}");
    assert_eq!(one(&events, "response_complete")["outcome"], "complete");

    for protocol in [Protocol::OpenAi, Protocol::Anthropic, Protocol::Raw] {
        let error = Reply {
            status: 429,
            streaming: false,
            ..reply(protocol, b"{\"error\":\"slow down\"}")
        };
        let events = observe(false, || error.events(A, REQUEST))?;
        assert_eq!(
            one(&events, "response_chunk")["piece"],
            "{\"error\":\"slow down\"}"
        );
        let outcome = match protocol {
            Protocol::Raw => "complete",
            _ => "provider_error",
        };
        assert_eq!(one(&events, "response_complete")["outcome"], outcome);
    }
    Ok(())
}

#[test]
fn a_response_before_the_end_of_the_upload_is_sent_once() -> Result<()> {
    // Only the body tells whether this path is a conversation.
    let chat_answer = br#"{"choices":[{"message":{"content":"answer"},"finish_reason":"stop"}]}"#;
    for (request, content) in [(REQUEST, "answer"), (br#"{"input":"text"}"#.as_slice(), "")] {
        let events = observe(false, || {
            let size = request.len();
            let body = BodySummary {
                request_bytes: size as u64,
                request_complete: true,
                response_bytes: chat_answer.len() as u64,
            };
            vec![
                start(A, "/custom", "identity"),
                chunk(A, 1, 0, request),
                headers(A, 2, 200, false, "identity"),
                response_chunk(A, 3, 0, chat_answer),
                complete(A, 4, size),
                terminal(A, 5, 200, body, false),
            ]
        })?;
        assert_eq!(
            types(&events),
            [
                "exchange_started",
                "upstream_responded",
                "request_complete",
                "request_sent",
                "response_frame",
                "response_chunk",
                "response_complete",
                "exchange_finished"
            ]
        );
        assert_eq!(one(&events, "response_complete")["content"], content);
    }
    Ok(())
}

#[test]
fn a_failed_request_gives_no_response_events() -> Result<()> {
    let events = observe(false, || {
        vec![
            start(A, CHAT, "identity"),
            event(
                A,
                1,
                EventKind::Failed {
                    cause: Failure::UpstreamConnect,
                    provider_status: None,
                    proxy_status: Some(502.try_into().unwrap()),
                    body: BodySummary {
                        request_bytes: 0,
                        response_bytes: 0,
                        request_complete: false,
                    },
                },
            ),
        ]
    })?;
    assert_eq!(
        types(&events),
        [
            "exchange_started",
            "request_complete",
            "upstream_failed",
            "exchange_finished"
        ]
    );
    assert_eq!(one(&events, "upstream_failed")["error"], "upstream_connect");
    assert_eq!(one(&events, "request_complete")["complete"], false);
    Ok(())
}

#[test]
fn a_credential_in_an_openai_request_reaches_no_script() -> Result<()> {
    check_credential(CHAT)
}

#[test]
fn a_credential_in_an_anthropic_request_reaches_no_script() -> Result<()> {
    check_credential(MESSAGES)
}

#[test]
fn a_credential_outside_conversations_reaches_no_script() -> Result<()> {
    check_credential("/v1/models")
}

fn check_credential(path: &str) -> Result<()> {
    const TOKEN: &str = "made-up-token";
    let request = json!({"mcp_servers":[{"url":"u","authorization_token":TOKEN}],
        "messages":[{"role":"user","content":"hi"}]})
    .to_string();
    let valid = request.as_bytes();
    let cut_off = &valid[..valid.len() - 4];
    let compressed = gzip(valid);
    let mut damaged = compressed.clone();
    damaged[12] ^= 0xff;
    let short = &compressed[..compressed.len() - 4];
    for (body, coding, done, issue) in [
        (valid, "identity", true, None),
        (&compressed, "gzip", true, None),
        (cut_off, "identity", true, Some("invalid JSON")),
        (valid, "identity", false, Some("incomplete upload")),
        (&compressed, "gzip", false, Some("incomplete upload")),
        (&damaged, "gzip", true, Some("invalid request encoding")),
        (short, "gzip", true, Some("incomplete request encoding")),
        (valid, "unknown", true, Some("unsupported request encoding")),
        (
            b"token made-up-token",
            "identity",
            true,
            Some("invalid JSON"),
        ),
        (b"\xffmade-up-token", "identity", true, Some("invalid JSON")),
    ] {
        for raw in [false, true] {
            let events = observe(raw, || {
                let mut events = other(body, coding, done, b"{}");
                events[0] = start(A, path, coding);
                events
            })?;
            let request = one(&events, "request_complete");
            assert_eq!(request["body_issue"], json!(issue), "{path} {coding}");
            assert_eq!(request["body_bytes"], body.len());
            assert_eq!(request["complete"], done);
            let text = request["body"].as_str().unwrap();
            assert_eq!(text.contains("[REDACTED]"), issue.is_none());
            assert_eq!(text.is_empty(), issue.is_some());
            assert!(!json!(events).to_string().contains(TOKEN));
        }
    }
    Ok(())
}

#[test]
fn a_readable_request_arrives_unchanged() -> Result<()> {
    let body = b"{\"z\": 1,  \"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}\n";
    let events = observe(false, || Reply::json(b"{}").events(A, body))?;
    let text = one(&events, "request_complete")["body"].clone();
    assert_eq!(text, String::from_utf8(body.to_vec())?);
    Ok(())
}

#[test]
fn headers_and_the_path_arrive_without_a_query() -> Result<()> {
    let events = observe(false, || {
        let mut events = other(b"{}", "identity", true, b"{}");
        if let EventKind::RequestStarted { path, headers, .. } = &mut events[0].kind {
            *path = Some("/v1/models?key=secret".into());
            headers.session_headers = vec![("session_id", "client-session".into())];
        }
        events
    })?;
    assert!(!json!(events).to_string().contains("secret"));
    for event in &events {
        for (name, value) in [
            ("exchange_id", A.to_string()),
            ("connection_id", CONNECTION.to_string()),
            ("method", "POST".into()),
            ("path", "/v1/models".into()),
            ("protocol", "openai".into()),
        ] {
            assert_eq!(event[name], value);
        }
    }
    let started = &events[0];
    assert_eq!(started["session_id"], "client-session");
    assert_eq!(
        started["headers"],
        json!({"user_agent":"client","sdk_fingerprint":"sdk","retry_count":2,
            "anthropic_version":null,"anthropic_beta":[]})
    );
    let responded = one(&events, "upstream_responded");
    assert_eq!(responded["status"], 200);
    assert_eq!(responded["streaming"], false);
    assert_eq!(
        responded["headers"],
        json!({"provider_request_id":"provider","lb_request_id":"balancer",
            "provider_receive_time":"time","content_encoding":"identity"})
    );
    let finished = one(&events, "exchange_finished");
    assert_eq!(finished["req_bytes"], 2);
    assert_eq!(finished["res_bytes"], 2);
    assert_eq!(finished["duration_ms"], 21);
    Ok(())
}

#[test]
fn a_closed_subscriber_does_not_stop_the_others() -> Result<()> {
    let (_dir, mut writer, _db) = store()?;
    let mut bus = EventBus::default();
    let first = bus.subscribe();
    drop(bus.subscribe());
    let last = bus.subscribe();
    let mut capture = ExchangeCapture::new(&mut writer).with_events(bus);
    for event in Reply::json(b"{}").events(A, REQUEST) {
        capture.apply(&event)?;
    }
    let first = received(&first);
    assert!(!first.is_empty());
    assert_eq!(first, received(&last));
    Ok(())
}

#[test]
fn a_damaged_or_unknown_encoding_keeps_the_readable_bytes() -> Result<()> {
    let body = br#"{"choices":[{"message":{"content":"answer"},"finish_reason":"stop"}]}"#;
    let compressed = gzip(body);
    for protocol in [Protocol::OpenAi, Protocol::Anthropic] {
        for (bytes, coding) in [
            (&compressed[..compressed.len() - 4], "gzip"),
            (body.as_slice(), "unknown"),
        ] {
            let damaged = Reply {
                streaming: false,
                coding,
                ..reply(protocol, bytes)
            };
            let events = observe(false, || damaged.events(A, REQUEST))?;
            assert_eq!(raw(one(&events, "response_frame")), body);
            let chunk = one(&events, "response_chunk");
            assert_eq!(chunk["piece"], String::from_utf8(body.to_vec())?);
            let complete = one(&events, "response_complete");
            assert_eq!(complete["outcome"], "incomplete");
        }
    }
    Ok(())
}

#[test]
fn an_answer_without_a_body_completes_the_response() -> Result<()> {
    for protocol in [Protocol::OpenAi, Protocol::Anthropic, Protocol::Raw] {
        for streaming in [false, true] {
            let empty = Reply {
                status: 204,
                streaming,
                ..reply(protocol, b"")
            };
            let events = observe(false, || empty.events(A, REQUEST))?;
            assert_eq!(
                types(&events)[3..],
                [
                    "upstream_responded",
                    "response_frame",
                    "response_chunk",
                    "response_complete",
                    "exchange_finished"
                ]
            );
            let complete = one(&events, "response_complete");
            assert_eq!(complete["content"], "");
            assert_eq!(complete["thinking"], "");
            assert_eq!(complete["res_bytes"], 0);
        }
    }
    Ok(())
}

#[test]
fn a_last_line_feed_that_never_arrives_does_not_hide_the_end() -> Result<()> {
    let body = openai_stream().replace('\n', "\r\n");
    let body = body.strip_suffix('\n').unwrap();
    for failed in [false, true] {
        let cut = Reply {
            failed,
            ..reply(Protocol::OpenAi, body.as_bytes())
        };
        let events = observe(false, || cut.events(A, REQUEST))?;
        let complete = one(&events, "response_complete");
        assert_eq!(complete["outcome"], "complete");
    }
    Ok(())
}

#[test]
fn a_response_that_already_failed_is_complete_when_the_client_leaves() -> Result<()> {
    for protocol in [Protocol::OpenAi, Protocol::Anthropic] {
        for (status, outcome) in [(429, "provider_error"), (200, "incomplete")] {
            let left = Reply {
                status,
                failed: true,
                ..reply(protocol, b"data: {broken\n\n")
            };
            let events = observe(false, || left.events(A, REQUEST))?;
            let complete = one(&events, "response_complete");
            assert_eq!(complete["outcome"], outcome);
        }
    }
    Ok(())
}
