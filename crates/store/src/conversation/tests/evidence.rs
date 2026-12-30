use super::*;

fn persist(writer: &mut ConversationStore, capture: ParsedCapture, seq: i64) -> Result<()> {
    let expected = capture.inputs.clone();
    let (position, _) = writer.apply(capture, None)?;
    assert_eq!(position, Some(seq));
    let recorded = inputs(&writer.store.db, seq)?;
    if expected
        .iter()
        .any(|event| matches!(event, ParsedEvent::RequestComplete { .. }))
    {
        // One for the unknown thread response, one for the supplied candidates.
        assert_eq!(recorded.len(), expected.len() + 2);
        assert!(
            recorded[expected.len()..]
                .iter()
                .all(|event| matches!(event, ParsedEvent::CaptureIssue { .. }))
        );
        assert_eq!(recorded[..expected.len()], expected);
    } else {
        assert_eq!(recorded, expected);
    }
    Ok(())
}

#[test]
fn growing_histories_share_content_and_preserve_request_metadata() -> Result<()> {
    let dir = tempdir()?;
    let mut writer = ConversationStore::open(dir.path())?;
    let extra = br#"{"sampling_mode":"fast"}"#;
    let params = br#"{"temperature":0}"#;
    let tools = br#"[{"name":"read"}]"#;
    let context = b"prefix";
    let mut req = Request {
        model: Some("requested".into()),
        extra_hash: Some(blobs::hash(extra)),
        cache_retention: Some("1h".into()),
        tools: Some(blobs::hash(tools)),
        tools_bytes: Some(tools.len() as i64),
        params: Some(blobs::hash(params)),
        provider_context: Some(blobs::hash(context)),
        provider_context_bytes: Some(context.len() as i64),
        thread: Some(ThreadRef {
            kind: "continue".into(),
            previous_message_id: Some("m1".into()),
            object: json!({"previous_message_id":"m1"}),
        }),
        unresolved_thread: true,
        correlation: Some(Correlation {
            status: "ambiguous".into(),
            candidates: vec!["left".into(), "right".into()],
        }),
        group: Some(SessionGroup {
            session_id: "group".into(),
            device_id: Some("device".into()),
            account_uuid: Some("account".into()),
            role: "agent".into(),
        }),
        messages: vec![],
    };
    for (seq, id) in [(1, ID), (2, OTHER)] {
        let mut capture = ParsedCapture::new(id, 1);
        let mut begin = started();
        if let ParsedEvent::ExchangeStarted { identity, .. } = &mut begin {
            *identity = None;
        }
        capture.inputs.push(begin);
        if seq == 1 {
            capture.add_content("text", b"again");
            capture.add_content("params", params);
            capture.add_content("tools", tools);
            capture.add_content("provider_context", context);
            capture.add_content("extra", extra);
            capture.add_content("block", b"x\r\n");
        }
        let mut user_message = message("user", b"again");
        user_message.opens_turn = Some(false);
        user_message.blocks.push(Block {
            kind: "tag".into(),
            extra_hash: None,
            content_hash: blobs::hash(b"x\r\n"),
            bytes: 3,
        });
        req.messages.push(user_message);
        capture.inputs.push(ParsedEvent::RequestComplete {
            ts_us: T,
            complete: true,
            body_bytes: seq * 200,
            identity: Some(HarnessIdentity {
                harness_id: "h".into(),
                source: "prompt_cache_key".into(),
            }),
            request: Some(Box::new(req.clone())),
        });
        persist(&mut writer, capture, seq)?;
        let message_count: i64 = writer.store.db.query_row(
            "SELECT json_array_length(inputs_json, '$[1].request.messages')
             FROM parsed_change WHERE change_seq=?1 AND tracker_version=1",
            [seq],
            |row| row.get(0),
        )?;
        assert_eq!(message_count, seq);
        assert_eq!(count(&writer.store.db, "blob"), 6);
    }
    assert_eq!(writer.store.get(&blobs::hash(b"x\r\n"))?, b"x\r\n");
    assert_eq!(count(&writer.store.db, "event"), 0);
    Ok(())
}

fn headers(status: u16) -> ParsedEvent {
    ParsedEvent::UpstreamResponded {
        ts_us: T,
        status,
        streaming: status == 200,
        content_encoding: Some("gzip".into()),
        provider_request_id: Some("req".into()),
        lb_request_id: Some("lb".into()),
        provider_receive_time: Some("time".into()),
    }
}

fn completion(
    outcome: ResponseOutcome,
    sections: Vec<Section>,
    message: Option<String>,
) -> ParsedEvent {
    ParsedEvent::ResponseComplete {
        ts_us: T,
        sections,
        finish_reason: None,
        response_id: message.as_ref().map(|_| "m2".into()),
        response_created: Some(42),
        served_model: Some("served".into()),
        usage: Some(Usage {
            extra_hash: None,
            prompt_tokens: Some(0),
            completion_tokens: None,
            total_tokens: Some(5),
            reasoning_tokens: Some(1),
            cached_tokens: Some(2),
            cache_write_tokens: Some(3),
            cache_write_5m_tokens: Some(1),
            cache_write_1h_tokens: Some(2),
        }),
        provider_message: message,
        outcome,
        res_bytes: 80,
        extra_hash: None,
    }
}

#[test]
fn pending_calls_provider_blocks_and_thread_suffix_survive_without_raw() -> Result<()> {
    let dir = tempdir()?;
    let mut writer = ConversationStore::open(dir.path())?;
    let call_fields = br#"{"execution":"local"}"#;
    let usage_fields = br#"{"provider_units":17}"#;
    let mut first = ParsedCapture::new(ID, 0);
    first.inputs = vec![
        started(),
        headers(200),
        ParsedEvent::ToolCall {
            ts_us: T,
            call: Call {
                extra_hash: Some(blobs::hash(call_fields)),
                ..call(4, "a")
            },
        },
    ];
    first.add_content("extra", call_fields);
    first.add_content("call", b"read\n{}");
    persist(&mut writer, first, 1)?;

    assert!(
        matches!(&inputs(&writer.store.db, 1)?[2], ParsedEvent::ToolCall { call, .. } if call.index == 4)
    );
    let signed = br#"[{"type":"thinking","thinking":"abc","signature":"AA=="}]"#;
    let mut capture = ParsedCapture::new(ID, 1);
    capture.add_content("provider_message", signed);
    capture.add_content("text", b"abc");
    let sections = vec![
        Section {
            kind: "Thinking".into(),
            provider_index: Some(2),
            provider_type: Some("thinking".into()),
            content_hash: blobs::hash(b"abc"),
            bytes: 3,
            ..Default::default()
        },
        Section {
            kind: "ToolCall".into(),
            provider_index: Some(4),
            provider_id: Some("a".into()),
            provider_type: Some("tool_use".into()),
            call_id: Some("a".into()),
            content_hash: blobs::hash(b"read\n{}"),
            bytes: 7,
            ..Default::default()
        },
    ];
    for (ordinal, block) in sections.iter().enumerate() {
        capture.inputs.push(ParsedEvent::ResponseBlock {
            ts_us: T,
            ordinal,
            name: block.call_id.as_ref().map(|_| "read".into()),
            block: block.clone(),
        });
    }
    let mut complete = completion(
        ResponseOutcome::Complete,
        sections,
        Some(blobs::hash(signed)),
    );
    if let ParsedEvent::ResponseComplete {
        usage: Some(usage), ..
    } = &mut complete
    {
        usage.extra_hash = Some(blobs::hash(usage_fields));
    }
    capture.add_content("extra", usage_fields);
    capture.inputs.push(complete);
    persist(&mut writer, capture, 2)?;
    assert_eq!(writer.store.get(&blobs::hash(signed))?, signed);
    assert_eq!(writer.store.get(&blobs::hash(call_fields))?, call_fields);
    assert_eq!(writer.store.get(&blobs::hash(usage_fields))?, usage_fields);
    assert_eq!(count(&writer.store.db, "event"), 0);
    Ok(())
}

#[test]
fn provider_errors_and_partial_transport_failures_remain_distinct_without_steps() -> Result<()> {
    let dir = tempdir()?;
    let mut writer = ConversationStore::open(dir.path())?;
    let mut rejected = ParsedCapture::new(ID, 0);
    rejected.inputs = vec![
        headers(429),
        completion(ResponseOutcome::ProviderError, vec![], None),
        ParsedEvent::ExchangeFinished {
            ts_us: T,
            req_bytes: 20,
            res_bytes: 80,
            duration_ms: 10,
            sections: vec![],
        },
    ];
    persist(&mut writer, rejected, 1)?;

    let mut partial = ParsedCapture::new(OTHER, 0);
    partial.add_content("text", b"a");
    partial.add_content("text", b"b");
    let sections = [("Prose", b"a"), ("InlineThinking", b"b")].map(|(kind, text)| Section {
        kind: kind.into(),
        content_hash: blobs::hash(text),
        bytes: 1,
        ..Default::default()
    });
    partial.inputs = vec![
        headers(200),
        completion(ResponseOutcome::Incomplete, vec![], None),
        ParsedEvent::UpstreamFailed {
            ts_us: T,
            req_bytes: Some(20),
            res_bytes: Some(80),
            duration_ms: Some(15),
            provider_status: Some(200),
            proxy_status: Some(502),
            cause: "upstream_body".into(),
            sections: sections.into(),
        },
    ];
    partial.issue(CaptureIssue {
        kind: IssueKind::Interrupted,
        stage: "response",
        detail: "incomplete body",
        ..issue()
    });
    persist(&mut writer, partial, 2)?;
    assert_eq!(count(&writer.store.db, "step"), 0);
    assert_eq!(count(&writer.store.db, "event"), 0);
    assert_eq!(count(&writer.store.db, "capture_issue"), 1);
    Ok(())
}
