use super::*;

fn begin(method: &str, path: &str, media: Option<&str>, coding: &str) -> TransportEvent {
    let mut first = start(A, path, coding);
    if let EventKind::RequestStarted {
        method: verb,
        content_headers,
        headers,
        ..
    } = &mut first.kind
    {
        *verb = method.parse().unwrap();
        content_headers.content_type = media.map(|value| value.parse().unwrap());
        headers
            .session_headers
            .push(("session_id", "header".into()));
    }
    first
}

fn no_conversation(db: &Connection, raw: bool) {
    for table in [
        "capture_issue",
        "session",
        "turn",
        "step",
        "section",
        "context_entry",
    ] {
        assert_eq!(count(db, table), 0, "{table}");
    }
    assert_eq!(count(db, "blob WHERE kind != 'chunk'"), 0);
    assert_eq!(count(db, "blob") > 0, raw);
}

#[test]
fn non_chat_exchanges_retain_only_transport_metadata() -> Result<()> {
    let json = Some("application/json");
    for (method, path, media, body) in [
        ("GET", "/v1/models", None, b"".as_slice()),
        ("HEAD", "/health", None, b""),
        ("OPTIONS", CHAT, json, PROMPT),
        ("DELETE", "/v1/files/one", None, b"bad bytes"),
        ("POST", "/v1/embeddings", json, br#"{"input":"secret"}"#),
        (
            "POST",
            "/v1/responses",
            None,
            br#"{"input":[{"messages":[]}]}"#,
        ),
        ("POST", "/v1/completions", json, br#"{"prompt":"secret"}"#),
        (
            "POST",
            "/files",
            Some("multipart/form-data; boundary=b"),
            PROMPT,
        ),
        ("POST", "/v1/messages/count_tokens", json, PROMPT),
        ("POST", "/custom", json, br#"["messages"]"#),
    ] {
        let (_dir, mut writer, db) = store()?;
        let reply = if method == "HEAD" {
            b"".as_slice()
        } else {
            b"malformed response"
        };
        let mut events = Reply::json(reply).events(A, body);
        events[0] = begin(method, &format!("{path}?private"), media, "identity");
        assert!(send(&mut writer, false, events)?.is_empty());
        let recorded = recorded(&db, A);
        let [
            ParsedEvent::ExchangeStarted {
                method: verb,
                path: Some(target),
                user_agent: Some(agent),
                sdk_fingerprint: Some(sdk),
                retry_count: Some(2),
                identity: Some(header),
                ..
            },
            ParsedEvent::RequestComplete {
                complete: true,
                request: None,
                body_bytes,
                identity: Some(key),
                ..
            },
            ParsedEvent::UpstreamResponded {
                status: 200,
                streaming: false,
                provider_request_id: Some(provider),
                ..
            },
            ParsedEvent::ExchangeFinished {
                req_bytes,
                res_bytes,
                duration_ms: 21,
                sections,
                ..
            },
        ] = recorded.as_slice()
        else {
            panic!("{method} {path}: {recorded:?}")
        };
        assert_eq!((verb.as_str(), target.as_str()), (method, path));
        assert_eq!(
            (agent.as_str(), sdk.as_str(), provider.as_str()),
            ("client", "sdk", "provider")
        );
        assert_eq!(header, key);
        assert_eq!(*body_bytes, body.len() as i64);
        assert_eq!(req_bytes, body_bytes);
        assert_eq!(*res_bytes, reply.len() as i64);
        assert!(sections.is_empty());
        no_conversation(&db, false);
    }
    Ok(())
}

#[test]
fn model_discovery_failures_keep_status_and_cause_without_parsing() -> Result<()> {
    for connected in [false, true] {
        let (_dir, mut writer, db) = store()?;
        let mut events = vec![
            begin("GET", "/v1/models", None, "unknown"),
            complete(A, 1, 0),
        ];
        let mut body = BodySummary {
            request_complete: true,
            request_bytes: 0,
            response_bytes: 0,
        };
        if connected {
            body.response_bytes = 3;
            events.extend([
                headers(A, 2, 503, false, "unknown"),
                response_chunk(A, 3, 0, b"bad"),
                terminal(A, 4, 503, body, false),
            ]);
        } else {
            events.push(event(
                A,
                2,
                EventKind::Failed {
                    cause: Failure::UpstreamConnect,
                    provider_status: None,
                    proxy_status: Some(502u16.try_into()?),
                    body,
                },
            ));
        }
        send(&mut writer, false, events)?;
        let facts = recorded(&db, A);
        if connected {
            assert!(matches!(
                &facts[2..],
                [
                    ParsedEvent::UpstreamResponded { status: 503, .. },
                    ParsedEvent::ExchangeFinished { res_bytes: 3, .. }
                ]
            ));
        } else {
            assert!(
                matches!(&facts[2..], [ParsedEvent::UpstreamFailed { cause, proxy_status:Some(502), .. }] if cause == "upstream_connect")
            );
        }
        no_conversation(&db, false);
    }
    Ok(())
}

#[test]
fn custom_chat_and_standard_chat_produce_the_same_conversation() -> Result<()> {
    let mut baseline = None;
    for (path, media) in [
        (CHAT, Some("text/plain")),
        ("/custom", None),
        ("/custom", Some("Application/Vnd.Chat+Json; charset=UTF-8")),
    ] {
        let (_dir, mut writer, db) = store()?;
        let mut events = Reply::sse(PARALLEL.as_bytes()).events(A, PROMPT);
        events[0] = begin("POST", path, media, "identity");
        let changes = send(&mut writer, false, events)?;
        assert!(!changes.is_empty());
        let facts = recorded(&db, A);
        let conversation = (changes, facts[1..].to_vec());
        if let Some(expected) = &baseline {
            assert_eq!(expected, &conversation);
        } else {
            baseline = Some(conversation);
        }
        assert_eq!(count(&db, "capture_issue"), 0);
    }
    Ok(())
}

#[test]
fn a_present_messages_field_requires_a_valid_chat_request() -> Result<()> {
    for path in [CHAT, "/custom"] {
        for bytes in [b"{".as_slice(), br#"{"messages":null}"#] {
            let (_dir, mut writer, db) = store()?;
            send(
                &mut writer,
                false,
                vec![
                    start(A, path, "identity"),
                    chunk(A, 1, 0, bytes),
                    complete(A, 2, bytes.len()),
                ],
            )?;
            assert!(matches!(
                inputs(&db, 2).as_slice(),
                [
                    ParsedEvent::RequestComplete { request: None, .. },
                    ParsedEvent::CaptureIssue { .. }
                ]
            ));
            assert_eq!(count(&db, "capture_issue WHERE stage='request'"), 1);
        }
    }
    Ok(())
}

fn early(
    db: &Connection,
    writer: &mut ConversationStore,
    raw: bool,
    first: TransportEvent,
    body: &[u8],
    abandon: bool,
) -> Result<()> {
    let parser = ExchangeCapture::new(writer);
    let mut parser = if raw { parser.with_raw() } else { parser };
    let split = body.len() / 2;
    let mut reply = response_chunk(A, 3, 0, PARALLEL.as_bytes());
    reply.observed_at += Duration::from_micros(10);
    for e in [
        first,
        chunk(A, 1, 0, &body[..split]),
        headers(A, 2, 200, true, "identity"),
        reply,
        chunk(A, 4, split, &body[split..]),
    ] {
        assert!(parser.apply(&e)?.1.is_empty());
        assert_eq!(
            count(db, "event"),
            if raw { e.sequence as i64 + 1 } else { 0 }
        );
    }
    assert!(matches!(
        recorded(db, A).as_slice(),
        [
            ParsedEvent::ExchangeStarted { .. },
            ParsedEvent::UpstreamResponded {
                streaming: true,
                ..
            }
        ]
    ));
    no_conversation(db, raw);
    if !abandon {
        let mut end = complete(A, 5, body.len());
        end.observed_at += Duration::from_micros(20);
        parser.apply(&end)?;
    }
    let summary = BodySummary {
        request_bytes: body.len() as u64,
        request_complete: !abandon,
        response_bytes: PARALLEL.len() as u64,
    };
    let last = if abandon { 5 } else { 6 };
    parser.apply(&terminal(A, last, 200, summary, false))?;
    let change = inputs(db, 3);
    let ParsedEvent::RequestComplete {
        complete,
        body_bytes,
        identity: Some(id),
        ..
    } = &change[0]
    else {
        panic!("missing upload disposition");
    };
    assert_eq!(*complete, !abandon);
    assert_eq!(*body_bytes, body.len() as i64);
    assert_eq!(id.harness_id, "header");
    assert_eq!(count(db, "event"), if raw { last as i64 + 1 } else { 0 });
    Ok(())
}

#[test]
fn early_calls_wait_for_custom_upload_classification() -> Result<()> {
    for raw in [false, true] {
        for (path, media, body, abandon) in [
            ("/custom", "application/json", PROMPT, false),
            (
                "/custom",
                "application/json",
                br#"{"input":"secret"}"#,
                false,
            ),
            ("/custom", "application/json", PROMPT, true),
            ("/audio", "audio/wav", b"malformed upload", false),
        ] {
            let (_dir, mut writer, db) = store()?;
            early(
                &db,
                &mut writer,
                raw,
                begin("POST", path, Some(media), "identity"),
                body,
                abandon,
            )?;
            if !abandon && body == PROMPT {
                let change = inputs(&db, 3);
                let [
                    ParsedEvent::RequestComplete {
                        request: Some(_), ..
                    },
                    ParsedEvent::ToolCall { ts_us, .. },
                    ParsedEvent::ToolCall { .. },
                    ParsedEvent::ResponseComplete {
                        outcome: ResponseOutcome::Complete,
                        ..
                    },
                ] = change.as_slice()
                else {
                    panic!("missing early calls")
                };
                assert_eq!(*ts_us, TIME + 10);
                assert_eq!(count(&db, "step WHERE kind='ToolCall'"), 2);
            } else {
                assert_eq!(recorded(&db, A).len(), 4);
                no_conversation(&db, raw);
            }
        }
    }
    Ok(())
}

#[test]
fn custom_upload_errors_wait_for_disposition_and_precede_early_calls() -> Result<()> {
    for raw in [false, true] {
        for (coding, detail) in [
            ("identity", "invalid chat request"),
            ("unsupported-secret", "unsupported request encoding"),
            ("gzip", "invalid request encoding"),
        ] {
            for abandon in [false, true] {
                let (_dir, mut writer, db) = store()?;
                early(
                    &db,
                    &mut writer,
                    raw,
                    begin("POST", "/custom", None, coding),
                    b"invalid bytes containing secret material",
                    abandon,
                )?;
                if abandon {
                    assert_eq!(recorded(&db, A).len(), 4);
                    no_conversation(&db, raw);
                } else {
                    assert!(matches!(
                        inputs(&db, 3).as_slice(),
                        [
                            ParsedEvent::RequestComplete { request: None, .. },
                            ParsedEvent::CaptureIssue { .. },
                            ParsedEvent::ToolCall { .. },
                            ParsedEvent::ToolCall { .. },
                            ParsedEvent::ResponseComplete { .. }
                        ]
                    ));
                    assert_eq!(count(&db, "capture_issue"), 1);
                    let actual: String = db.query_row(
                        "SELECT detail FROM capture_issue WHERE stage='request' AND kind='unparsed'",
                        [],
                        |r| r.get(0),
                    )?;
                    assert_eq!(actual, detail);
                    assert_eq!(count(&db, "session"), 0);
                }
            }
        }
    }
    Ok(())
}

#[test]
fn early_response_errors_are_published_only_for_chat() -> Result<()> {
    for raw in [false, true] {
        for coding in ["unsupported", "identity"] {
            for (body, abandon) in [(PROMPT, false), (PROMPT, true), (b"{}", false)] {
                let (_dir, mut writer, db) = store()?;
                let parser = ExchangeCapture::new(&mut writer);
                let mut parser = if raw { parser.with_raw() } else { parser };
                let invalid = b"data: broken\n\n";
                for e in [
                    start(A, "/custom", "identity"),
                    chunk(A, 1, 0, body),
                    headers(A, 2, 200, true, coding),
                    response_chunk(A, 3, 0, invalid),
                ] {
                    parser.apply(&e)?;
                }
                no_conversation(&db, raw);
                if !abandon {
                    parser.apply(&complete(A, 4, body.len()))?;
                }
                let summary = BodySummary {
                    request_bytes: body.len() as u64,
                    request_complete: !abandon,
                    response_bytes: invalid.len() as u64,
                };
                parser.apply(&terminal(
                    A,
                    if abandon { 4 } else { 5 },
                    200,
                    summary,
                    false,
                ))?;
                if !abandon && body == PROMPT {
                    assert!(matches!(
                        inputs(&db, 3).as_slice(),
                        [
                            ParsedEvent::RequestComplete {
                                request: Some(_),
                                ..
                            },
                            ParsedEvent::CaptureIssue { .. }
                        ]
                    ));
                    assert_eq!(count(&db, "capture_issue WHERE stage='response'"), 1);
                } else {
                    no_conversation(&db, raw);
                    assert_eq!(recorded(&db, A).len(), 4);
                }
            }
        }
    }
    Ok(())
}

#[test]
fn retrying_a_metadata_exchange_returns_the_original_positions() -> Result<()> {
    for header in [false, true] {
        let (dir, mut writer, db) = store()?;
        let mut events = Reply::json(b"reply").events(A, br#"{"input":"private"}"#);
        events[0] = if header {
            begin("POST", "/embeddings", None, "identity")
        } else {
            start(A, "/embeddings", "identity")
        };
        let submit = |writer: &mut ConversationStore| -> Result<()> {
            let mut parser = ExchangeCapture::new(writer);
            let mut positions = Vec::new();
            for event in &events {
                let (position, updates) = parser.apply(event)?;
                assert!(updates.is_empty());
                positions.push(position);
            }
            assert_eq!(positions, [Some(1), None, Some(2), Some(3), None, Some(4)]);
            assert_eq!(count(&db, "parsed_change"), 4);
            no_conversation(&db, false);
            Ok(())
        };
        submit(&mut writer)?;
        submit(&mut writer)?;
        writer.close()?;
        let mut reopened = ConversationStore::open(dir.path())?;
        submit(&mut reopened)?;
    }
    Ok(())
}

#[test]
fn other_protocols_retain_metadata_and_their_headers() -> Result<()> {
    for protocol in [Protocol::Anthropic, Protocol::Raw] {
        for raw in [false, true] {
            let (_dir, mut writer, db) = store()?;
            let mut events = Reply::json(b"{}").events(A, PROMPT);
            let EventKind::RequestStarted {
                protocol: assigned,
                headers,
                ..
            } = &mut events[0].kind
            else {
                unreachable!()
            };
            *assigned = protocol;
            headers.anthropic_version = Some("2023-06-01".into());
            headers.anthropic_beta = vec!["second".into(), "first".into()];
            assert!(send(&mut writer, raw, events)?.is_empty());
            assert!(
                matches!(&recorded(&db, A)[0], ParsedEvent::ExchangeStarted {
                    protocol: name, anthropic_version: Some(version), anthropic_beta, ..
                } if name == protocol.name() && version == "2023-06-01"
                    && *anthropic_beta == ["second", "first"])
            );
            no_conversation(&db, raw);
            if raw {
                let payload: String = db.query_row(
                    "SELECT payload FROM event WHERE type='raw_request_started'",
                    [],
                    |r| r.get(0),
                )?;
                let payload: Value = serde_json::from_str(&payload)?;
                assert_eq!(payload["anthropic_version"], "2023-06-01");
                assert_eq!(payload["anthropic_beta"], json!(["second", "first"]));
            }
        }
    }
    Ok(())
}
