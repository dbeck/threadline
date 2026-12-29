use super::*;

#[derive(Debug, Clone, Copy, PartialEq)]
enum Pause {
    Metadata,
    Prose,
    Arguments,
    Call,
    Done,
    InvalidUpload,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Identity {
    Header,
    CacheKey,
    Anonymous,
}

use Identity::*;
use Pause::*;

async fn pause(run: &Run, proxy: &Proxy, point: Pause, body: &str, header: bool) -> Result<Stream> {
    let mut stream = match point {
        Metadata => Stream::open(run, proxy, "/v1/embeddings", "{}", false).await?,
        InvalidUpload => Stream::open(run, proxy, CHAT, "{invalid", false).await?,
        _ => Stream::open(run, proxy, CHAT, body, header).await?,
    };
    stream.begin("identity").await?;
    stream.frame(PROSE).await?;
    if matches!(point, Arguments | Call | Done) {
        stream.frame(&arguments("first")).await?;
    }
    if matches!(point, Call | Done) {
        stream.frame(FINISH).await?;
    }
    if point == InvalidUpload {
        stream
            .frame(r#"{"choices":[{"delta":{},"finish_reason":"stop"}]}"#)
            .await?;
    }
    if matches!(point, Done | InvalidUpload) {
        stream.frame(DONE).await?;
    }
    let last = match point {
        Call => "tool_call",
        Done | InvalidUpload => "response_complete",
        _ => "upstream_responded",
    };
    run.wait(&stream.id, last).await?;
    let inputs = run.inputs(&stream.id)?;
    assert!(inputs.iter().any(|k| k == "exchange_started"));
    assert_eq!(
        inputs.iter().filter(|k| *k == "tool_call").count(),
        usize::from(matches!(point, Call | Done))
    );
    assert_eq!(inputs.last().unwrap(), last, "{inputs:?}");
    if matches!(point, Done | InvalidUpload) {
        run.check_outcome(&stream.id)?;
    }
    Ok(stream)
}

fn check_recovery(run: &Run, id: &str, point: Pause, before: &[String]) -> Result<()> {
    let interrupted = !matches!(point, Done | InvalidUpload);
    let recoveries: i64 = run.db.query_row(
        "SELECT count(*) FROM parsed_change WHERE exchange_id=?1 AND source_key='recovery:'||?1",
        [id],
        |r| r.get(0),
    )?;
    assert_eq!(recoveries, i64::from(interrupted));
    let mut expected = before.to_vec();
    if interrupted {
        expected.push("capture_issue".into());
    }
    assert_eq!(run.inputs(id)?, expected);
    if !interrupted {
        run.check_outcome(id)?;
    }
    let mut stmt = run
        .db
        .prepare("SELECT stage,kind FROM capture_issue WHERE exchange_id=?1")?;
    let issues = stmt
        .query_map([id], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    match point {
        Done => assert!(issues.is_empty()),
        InvalidUpload => assert_eq!(issues, [("request".into(), "unparsed".into())]),
        _ => assert_eq!(issues, [("recovery".into(), "interrupted".into())]),
    }
    Ok(())
}

async fn recover(run: &Run, mut proxy: Proxy, stream: Stream, point: Pause) -> Result<Proxy> {
    let before = snapshot(&run.db)?;
    let inputs = run.inputs(&stream.id)?;
    let head = run.head()?;
    proxy.child.kill().await?;
    let first = run.launch(false).await?;
    let recovered = snapshot(&run.db)?;
    let mut unchanged = recovered.clone();
    if point == Call {
        unchanged.get_mut("step").unwrap().pop().unwrap();
        assert_eq!(count(&run.db, "step WHERE kind='ToolCall'")?, 1);
    }
    assert_eq!(unchanged, before);
    check_recovery(run, &stream.id, point, &inputs)?;
    let expected = head + i64::from(!matches!(point, Done | InvalidUpload));
    assert_eq!(run.head()?, expected);
    first.stop().await?;
    let second = run.launch(false).await?;
    assert_eq!(snapshot(&run.db)?, recovered);
    assert_eq!(run.head()?, expected);
    check_recovery(run, &stream.id, point, &inputs)?;
    Ok(second)
}

async fn interrupted(point: Pause, identity: Identity, kill: bool) -> Result<Run> {
    let (run, mut proxy) = Run::start(tempdir()?, false).await?;
    let messages = history("first");
    let header = identity == Header;
    let mut opening = json!({"model":"test","stream":true,"messages":&messages[..2]});
    if identity == CacheKey {
        opening["prompt_cache_key"] = json!("client");
    }
    let body = opening.to_string();
    if point == Metadata {
        run.chat(&proxy, &messages[..2], false)
            .await?
            .tool(&run, "first")
            .await?;
    }
    let stream = pause(&run, &proxy, point, &body, header).await?;
    let id = stream.id.clone();
    if kill {
        proxy = recover(&run, proxy, stream, point).await?;
    } else {
        drop(stream.client);
        run.wait(&id, "upstream_failed").await?;
    }
    let prior = snapshot(&run.db)?;
    if point == InvalidUpload {
        assert!(prior.values().all(Vec::is_empty));
    } else {
        assert_eq!(count(&run.db, "turn WHERE status='active'")?, 1);
        assert_eq!(count(&run.db, "step WHERE kind='UserMessage'")?, 1);
        assert_eq!(
            count(&run.db, "step WHERE kind='Prose'")?,
            i64::from(!kill || matches!(point, Metadata | Done)),
            "{point:?}"
        );
        assert_eq!(
            count(&run.db, "step WHERE kind='ToolCall'")?,
            i64::from(matches!(point, Metadata | Call | Done) || (!kill && point == Arguments)),
            "{point:?}"
        );
    }
    let continuation = if matches!(point, Metadata | Call | Done) {
        run.chat(&proxy, &messages[3..4], header).await?
    } else {
        Stream::open(&run, &proxy, CHAT, &body, header).await?
    };
    continuation.reply(&run, "done", "identity").await?;
    proxy.stop().await?;
    let after = snapshot(&run.db)?;
    assert!(after["step"].starts_with(&prior["step"]));
    let separate = identity == Anonymous && matches!(point, Prose | Arguments);
    assert_eq!(count(&run.db, "session")?, 1 + i64::from(separate));
    assert_eq!(
        count(&run.db, "turn WHERE status='active'")?,
        i64::from(separate)
    );
    assert_eq!(count(&run.db, "turn WHERE status='completed'")?, 1);
    assert_eq!(
        count(&run.db, "step WHERE kind='UserMessage'")?,
        1 + i64::from(separate)
    );
    if matches!(point, Call | Done | Metadata) {
        check_result(&run, "first")?;
    }
    assert!(threadline_store::verify(run.root())?.problems.is_empty());
    Ok(run)
}

// A disconnect flushes drafts that a kill loses. Compare the common steps
// in turn order, keeping the original call target and the continuation.
fn shared_steps(run: &Run, point: Pause) -> Result<Vec<String>> {
    let mut stmt = run.db.prepare(
        "SELECT json_array(z.rowid, z.harness_id, t.seq, t.status, t.end_reason,
                           s.kind, s.direction, s.content_hash, s.provider_id, s.provider_index,
                           parent.kind, parent.content_hash, parent.provider_id, s.total_tokens)
         FROM step s JOIN session z USING(session_id) JOIN turn t USING(turn_id)
         LEFT JOIN step parent ON parent.step_id=s.parent_id
         WHERE s.exchange_id != (SELECT exchange_id FROM parsed_change ORDER BY change_seq LIMIT 1)
            OR s.direction='request' OR (?1 AND s.kind='ToolCall')
         ORDER BY z.rowid, t.seq, s.seq",
    )?;
    Ok(stmt
        .query_map([point == Call], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

async fn compare_interruption(point: Pause, identity: Identity) -> Result<()> {
    let control = interrupted(point, identity, false).await?;
    let killed = interrupted(point, identity, true).await?;
    if matches!(point, Metadata | Done | InvalidUpload) {
        assert_eq!(normalized(&control.db)?, normalized(&killed.db)?);
        assert_eq!(parsed_hashes(&control.db)?, parsed_hashes(&killed.db)?);
    } else {
        assert_eq!(
            shared_steps(&control, point)?,
            shared_steps(&killed, point)?
        );
    }
    Ok(())
}

#[tokio::test]
async fn opening_retry_requires_identity_after_a_kill_before_finish() -> Result<()> {
    timeout(Duration::from_secs(30), async {
        for point in [Prose, Arguments] {
            for identity in [Header, CacheKey, Anonymous] {
                compare_interruption(point, identity).await?;
            }
        }
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn a_committed_call_accepts_its_result_before_and_after_done() -> Result<()> {
    timeout(Duration::from_secs(20), async {
        for point in [Call, Done] {
            for identity in [Header, Anonymous] {
                compare_interruption(point, identity).await?;
            }
        }
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn metadata_interruption_leaves_an_existing_conversation_intact() -> Result<()> {
    timeout(
        Duration::from_secs(10),
        compare_interruption(Metadata, Anonymous),
    )
    .await?
}

#[tokio::test]
async fn a_committed_response_survives_an_invalid_upload_and_missing_eof() -> Result<()> {
    timeout(
        Duration::from_secs(10),
        compare_interruption(InvalidUpload, Anonymous),
    )
    .await?
}

fn raw_events(run: &Run, id: &str) -> Result<Vec<String>> {
    let mut stmt = run
        .db
        .prepare("SELECT type FROM event WHERE exchange_id=?1 ORDER BY event_id")?;
    Ok(stmt
        .query_map([id], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

async fn pending_beside_completed(raw: bool) -> Result<()> {
    let (mut run, proxy) = Run::start_routes(tempdir()?, raw, 2).await?;
    let messages = history("first");
    let body = json!({"model":"test","stream":true,"messages":&messages[..2]}).to_string();
    let pending = pause(&run, &proxy, Call, &body, false).await?;
    let other = [json!({"role":"user","content":"unrelated"})];
    let completed = run
        .chat_at(&proxy, 1, &other, None)
        .await?
        .reply(&run, "finished", "identity")
        .await?;
    let id = pending.id.clone();
    let events = raw_events(&run, &id)?;
    let inputs = run.inputs(&completed)?;
    if raw {
        let last = events.last().unwrap();
        assert_eq!(last, "raw_response_chunk", "{events:?}");
    } else {
        assert!(events.is_empty());
    }

    run.origins.reverse();
    let proxy = recover(&run, proxy, pending, Call).await?;
    assert_eq!(raw_events(&run, &id)?, events);
    assert_eq!(run.inputs(&completed)?, inputs);
    let prior = snapshot(&run.db)?;
    run.chat_at(&proxy, 0, &messages[3..4], None)
        .await?
        .reply(&run, "done", "identity")
        .await?;
    proxy.stop().await?;
    assert!(snapshot(&run.db)?["step"].starts_with(&prior["step"]));
    assert_eq!(count(&run.db, "session")?, 2);
    assert_eq!(count(&run.db, "turn WHERE status='completed'")?, 2);
    assert_eq!(count(&run.db, "capture_issue")?, 1);
    check_result(&run, "first")?;
    assert!(threadline_store::verify(run.root())?.problems.is_empty());
    Ok(())
}

#[tokio::test]
async fn recovering_a_pending_call_leaves_the_other_listeners_exchange_unchanged() -> Result<()> {
    timeout(Duration::from_secs(20), async {
        for raw in [false, true] {
            pending_beside_completed(raw).await?;
        }
        Ok(())
    })
    .await?
}
