use super::*;

const RETRY_PROMPT: &[u8] =
    br#"{"prompt_cache_key":"session","messages":[{"role":"user","content":"work"}]}"#;

#[test]
fn interrupted_calls_keep_only_complete_arguments_and_the_verified_prefix() -> Result<()> {
    let calls = r#"data: {"choices":[{"delta":{"tool_calls":[
data: {"index":0,"id":"a","function":{"name":"read","arguments":"{}"}},
data: {"index":1,"id":"b","function":{"name":"read","arguments":"{\"file\":"}},
data: {"index":2}]}}]}

"#;
    for failed in [true, false] {
        let (_dir, mut writer, db) = store()?;
        let end = if failed { "" } else { DONE };
        let body = format!("{PREFIX}{calls}{end}");
        let reply = Reply {
            failed,
            ..Reply::sse(body.as_bytes())
        };
        send(&mut writer, false, reply.events(A, RETRY_PROMPT))?;
        let events = recorded(&db, A);
        let mut calls = events.iter().filter_map(|e| match e {
            ParsedEvent::ToolCall { call, .. } => Some(call.provider_id.as_str()),
            _ => None,
        });
        assert_eq!(calls.next(), Some("a"));
        assert_eq!(calls.next(), None);
        let sections = match events.last().unwrap() {
            ParsedEvent::UpstreamFailed { sections, .. } if failed => sections,
            ParsedEvent::ExchangeFinished { sections, .. } if !failed && sections.is_empty() => {
                let ParsedEvent::ResponseComplete {
                    sections,
                    outcome: ResponseOutcome::Incomplete,
                    ..
                } = response(&events)
                else {
                    panic!()
                };
                sections
            }
            _ => panic!(),
        };
        assert_eq!(sections.len(), 2);
        assert_eq!(sections[0].kind, "Prose");
        assert_eq!(sections[1].provider_id.as_deref(), Some("a"));
        assert_eq!(count(&db, "capture_issue"), i64::from(!failed));
        writer.close()?;
    }
    Ok(())
}

#[test]
fn done_cannot_commit_a_generation_before_the_gzip_checksum_is_verified() -> Result<()> {
    for corrupt in [false, true] {
        let (_dir, mut writer, db) = store()?;
        let mut bytes = encoding::encode("gzip", format!("{PREFIX}{DONE}").as_bytes());
        let trailer = bytes.len() - 8;
        if corrupt {
            bytes[trailer] ^= 1;
        }
        let mut events = Reply {
            coding: "gzip",
            width: trailer,
            ..Reply::sse(&bytes)
        }
        .events(A, RETRY_PROMPT);
        let terminal = events.pop().unwrap();
        let mut parser = ExchangeCapture::new(&mut writer);
        for event in events {
            parser.apply(&event)?;
            assert!(
                !recorded(&db, A)
                    .iter()
                    .any(|e| matches!(e, ParsedEvent::ResponseComplete { .. }))
            );
        }
        parser.apply(&terminal)?;
        let events = recorded(&db, A);
        let ParsedEvent::ResponseComplete {
            sections, outcome, ..
        } = response(&events)
        else {
            panic!()
        };
        assert_eq!(sections.len(), 1);
        assert_eq!(
            *outcome,
            if corrupt {
                ResponseOutcome::Incomplete
            } else {
                ResponseOutcome::Complete
            }
        );
        assert_eq!(count(&db, "capture_issue"), i64::from(corrupt));
        writer.close()?;
    }
    Ok(())
}

#[test]
fn only_verified_completions_close_the_turn() -> Result<()> {
    use ResponseOutcome::*;
    let valid = format!("{PREFIX}{STOP}");
    let missing = format!("{PREFIX}data: {{\"choices\":[{{\"delta\":{{}}}}]}}\n\n");
    let malformed = format!("{PREFIX}data: secret-invalid-json\n\n{DONE}");
    let empty = format!("data: {{\"id\":\"resp\"}}\n\n{PREFIX}data: {{}}\n\n{DONE}");
    let truncated = format!("{valid}data: [DONE]\n");
    let provider = format!("{PREFIX}data: {{\"error\":{{\"message\":\"secret\"}}}}\n\n{DONE}");
    let mut corrupt = encoding::encode("gzip", format!("{valid}{DONE}").as_bytes());
    corrupt.pop();
    let data = br#"{"choices":[{"message":{"content":"ok"}}]}"#;
    for (reply, expected, prefix, issues) in [
        (Reply::sse(valid.as_bytes()), Complete, true, 0),
        (Reply::sse(missing.as_bytes()), Incomplete, true, 1),
        (Reply::sse(malformed.as_bytes()), Incomplete, true, 1),
        (Reply::sse(empty.as_bytes()), Incomplete, true, 1),
        (Reply::sse(truncated.as_bytes()), Incomplete, true, 1),
        (Reply::sse(DONE.as_bytes()), Incomplete, false, 1),
        (Reply::sse(provider.as_bytes()), ProviderError, true, 0),
        (
            Reply::json(br#"{"error":{"message":"secret"}}"#),
            ProviderError,
            false,
            0,
        ),
        (
            Reply {
                status: 429,
                ..Reply::json(data)
            },
            ProviderError,
            false,
            0,
        ),
        (
            Reply::json(br#"{"choices":[{"message":"secret"}]}"#),
            Incomplete,
            false,
            1,
        ),
        (Reply::json(b"broken secret"), Incomplete, false, 1),
        (
            Reply {
                coding: "unknown",
                ..Reply::json(data)
            },
            Incomplete,
            false,
            1,
        ),
        (
            Reply {
                coding: "gzip",
                width: 3,
                ..Reply::sse(&corrupt)
            },
            Incomplete,
            true,
            1,
        ),
    ] {
        let (dir, mut writer, db) = store()?;
        send(&mut writer, false, reply.events(A, RETRY_PROMPT))?;
        let events = recorded(&db, A);
        let ParsedEvent::ResponseComplete {
            sections: items,
            outcome,
            ..
        } = response(&events)
        else {
            panic!()
        };
        assert_eq!(*outcome, expected, "{events:?}");
        assert_eq!(items.len(), usize::from(prefix));
        if prefix {
            assert_eq!(blob(&dir, &db, &items[0].content_hash), "the answer");
        }
        assert_eq!(count(&db, "capture_issue"), issues);
        assert_eq!(count(&db, "event"), 0);
        let status: String = db.query_row("SELECT status FROM turn", [], |r| r.get(0))?;
        assert_eq!(
            status,
            if expected == Complete {
                "completed"
            } else {
                "active"
            }
        );
        if issues > 0 {
            let detail: String = db.query_row(
                "SELECT detail FROM capture_issue WHERE kind='unparsed' AND stage='response'",
                [],
                |r| r.get(0),
            )?;
            assert!(detail.len() <= 512 && !detail.contains("secret"));
        }
        writer.close()?;
        if expected != Complete {
            let mut writer = ConversationStore::open(dir.path())?;
            send(
                &mut writer,
                false,
                Reply::json(data).events(B, RETRY_PROMPT),
            )?;
            assert_eq!(count(&db, "turn"), 1);
            assert_eq!(
                db.query_row("SELECT status FROM turn", [], |r| r.get::<_, String>(0))?,
                "completed"
            );
            writer.close()?;
        }
    }
    Ok(())
}

#[test]
fn disconnect_before_and_after_done_consumes_each_section_once() -> Result<()> {
    for done in [false, true] {
        let data = if done {
            format!("{PREFIX}{DONE}")
        } else {
            PREFIX.to_string()
        };
        let (dir, mut writer, db) = store()?;
        let reply = Reply {
            failed: true,
            ..Reply::sse(data.as_bytes())
        };
        let mut events = reply.events(A, RETRY_PROMPT);
        let end = events.pop().unwrap();
        let mut parser = ExchangeCapture::new(&mut writer);
        for event in events {
            parser.apply(&event)?;
        }
        let count_responses = || {
            recorded(&db, A)
                .iter()
                .filter(|e| matches!(e, ParsedEvent::ResponseComplete { .. }))
                .count()
        };
        assert_eq!(count_responses(), usize::from(done));
        let (_, effects) = parser.apply(&end)?;
        assert_eq!(count_responses(), usize::from(done));
        assert_eq!(effects.is_empty(), done);
        let events = recorded(&db, A);
        let Some(ParsedEvent::UpstreamFailed {
            sections: items,
            cause,
            provider_status: Some(200),
            proxy_status: None,
            duration_ms: Some(21),
            ..
        }) = events.last()
        else {
            panic!()
        };
        assert_eq!(cause, "downstream_cancelled");
        assert_eq!(items.len(), usize::from(!done));
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM step WHERE direction='response'",
                [],
                |r| r.get::<_, i64>(0)
            )?,
            1
        );
        writer.close()?;
        let mut writer = ConversationStore::open(dir.path())?;
        send(
            &mut writer,
            false,
            Reply::sse(format!("{PREFIX}{DONE}").as_bytes()).events(B, RETRY_PROMPT),
        )?;
        assert_eq!(count(&db, "turn"), if done { 2 } else { 1 });
        writer.close()?;
    }
    Ok(())
}

#[test]
fn no_generation_for_bodyless_responses_or_failed_connections() -> Result<()> {
    for failed in [false, true] {
        let (_dir, mut writer, db) = store()?;
        let mut events = Reply {
            status: 204,
            ..Reply::json(b"")
        }
        .events(A, PROMPT);
        if failed {
            events.truncate(3);
            events.push(event(
                A,
                3,
                EventKind::Failed {
                    cause: Failure::UpstreamConnect,
                    provider_status: None,
                    proxy_status: Some(502u16.try_into()?),
                    body: BodySummary {
                        request_bytes: PROMPT.len() as u64,
                        response_bytes: 0,
                        request_complete: true,
                    },
                },
            ));
        }
        send(&mut writer, false, events)?;
        let events = recorded(&db, A);
        assert!(
            !events
                .iter()
                .any(|e| matches!(e, ParsedEvent::ResponseComplete { .. }))
        );
        assert_eq!(count(&db, "capture_issue"), 0);
        if failed {
            assert!(matches!(
                events.last(),
                Some(ParsedEvent::UpstreamFailed {
                    provider_status: None,
                    proxy_status: Some(502),
                    ..
                })
            ));
        } else {
            assert!(matches!(
                events[2],
                ParsedEvent::UpstreamResponded { status: 204, .. }
            ));
        }
        writer.close()?;
    }
    Ok(())
}

#[test]
fn early_responses_wait_for_the_upload_or_its_abandonment() -> Result<()> {
    let response = format!("{PREFIX}{DONE}");
    let request = encoding::encode("gzip", PROMPT);
    for (abandon, raw) in [(true, false), (false, false), (true, true), (false, true)] {
        let (_dir, mut writer, db) = store()?;
        let parser = ExchangeCapture::new(&mut writer);
        let mut parser = if raw { parser.with_raw() } else { parser };
        let split = request.len() / 2;
        for e in [
            start(A, CHAT, "gzip"),
            chunk(A, 1, 0, &request[..split]),
            headers(A, 2, 200, true, "identity"),
            response_chunk(A, 3, 0, response.as_bytes()),
        ] {
            parser.apply(&e)?;
        }
        assert_eq!(count(&db, "parsed_change"), 2);
        let mut seq = 4;
        if !abandon {
            parser.apply(&chunk(A, 4, split, &request[split..]))?;
            parser.apply(&complete(A, 5, request.len()))?;
            seq += 2;
        }
        let len = if abandon { split } else { request.len() };
        let body = BodySummary {
            request_complete: !abandon,
            request_bytes: len as u64,
            response_bytes: response.len() as u64,
        };
        parser.apply(&terminal(A, seq, 200, body, false))?;
        assert_eq!(count(&db, "event"), if raw { seq as i64 + 1 } else { 0 });
        let change = inputs(&db, 3);
        let ParsedEvent::RequestComplete {
            complete,
            body_bytes,
            request,
            ..
        } = &change[0]
        else {
            panic!()
        };
        assert_eq!(*complete, !abandon);
        assert_eq!(*body_bytes, len as i64);
        assert_eq!(request.is_some(), !abandon);
        assert!(matches!(
            &change[1],
            ParsedEvent::ResponseComplete {
                outcome: ResponseOutcome::Complete,
                ..
            }
        ));
        assert_eq!(change.len(), if abandon { 3 } else { 2 });
        assert_eq!(count(&db, "turn"), i64::from(!abandon));
        assert_eq!(count(&db, "session"), i64::from(!abandon));
        writer.close()?;
    }
    Ok(())
}
