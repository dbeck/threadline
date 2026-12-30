use super::*;

const A: usize = 0;
const B: usize = 1;

pub fn user(text: &str) -> Value {
    json!({"role":"user","content":text})
}

pub fn text_rows(run: &Run, sql: &str) -> Result<Vec<String>> {
    let mut stmt = run.db.prepare(sql)?;
    Ok(stmt
        .query_map([], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Identity {
    Header,
    CacheKey,
    Anonymous,
}

// The requests share no history or call ID, so only the identity can join them.
async fn unrelated_requests(identity: Identity, restart: bool) -> Result<Run> {
    let (mut run, mut proxy) = Run::start_routes(tempdir()?, false, 2).await?;
    for (route, prompt) in [(A, "hello"), (B, "an unrelated opening")] {
        let mut body = json!({"model":"test","stream":true,"messages":[user(prompt)]});
        if identity == Identity::CacheKey {
            body["prompt_cache_key"] = json!("client");
        }
        let header = (identity == Identity::Header).then_some(CLIENT);
        Stream::open_at(&run, &proxy, route, CHAT, &body.to_string(), header)
            .await?
            .reply(&run, "done", "identity")
            .await?;
        if restart && route == A {
            // B keeps its index and receives the origin that served A.
            run.origins.reverse();
            proxy = run.restart(proxy, false, false).await?;
        }
    }
    proxy.stop().await?;
    let sessions = if identity == Identity::Anonymous {
        2
    } else {
        1
    };
    assert_eq!(count(&run.db, "session")?, sessions, "{identity:?}");
    assert_eq!(
        text_rows(&run, "SELECT kind FROM turn ORDER BY rowid")?,
        ["work", "work"]
    );
    Ok(run)
}

#[tokio::test]
async fn only_a_stated_identity_joins_unrelated_requests_on_two_listeners() -> Result<()> {
    timeout(Duration::from_secs(30), async {
        for identity in [Identity::Header, Identity::CacheKey, Identity::Anonymous] {
            let control = unrelated_requests(identity, false).await?;
            compare(&control, &unrelated_requests(identity, true).await?)?;
        }
        Ok(())
    })
    .await?
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Evidence {
    History,
    CallId,
    Header,
}

async fn across_listeners(evidence: Evidence, restart: bool) -> Result<Run> {
    let (mut run, mut proxy) = Run::start_routes(tempdir()?, false, 2).await?;
    let messages = history("first");
    let header = (evidence == Evidence::Header).then_some(CLIENT);
    if evidence == Evidence::Header {
        // Another session owns the same call ID, so the header must decide.
        run.chat_at(
            &proxy,
            B,
            &history("second")[..2],
            Some("X-Session-Id: other"),
        )
        .await?
        .tool(&run, "second")
        .await?;
    }
    let requests = match evidence {
        Evidence::History => [&messages[..2], &messages[..4], &messages[..]],
        Evidence::CallId => [&messages[..2], &messages[3..4], &messages[3..]],
        Evidence::Header => [&messages[..2], &messages[3..4], &messages[5..]],
    };
    let mut retained = Vec::new();
    let mut earlier = Vec::new();
    // Follow the origins when the listeners change places.
    let mut routes = [A, A, B];
    for phase in 0..3 {
        let stream = run
            .chat_at(&proxy, routes[phase], requests[phase], header)
            .await?;
        let id = match phase {
            0 => stream.tool(&run, "first").await?,
            1 => stream.reply(&run, "done", "identity").await?,
            _ => stream.reply(&run, "next", "identity").await?,
        };
        let steps = snapshot(&run.db)?.remove("step").unwrap();
        assert!(steps.starts_with(&earlier));
        earlier = steps;
        if restart {
            if phase == 1 {
                retained.push(id);
            }
            run.check_raw(&retained)?;
            run.origins.reverse();
            routes = routes.map(|route| 1 - route);
            proxy = run.restart(proxy, phase == 1, phase == 0).await?;
        }
    }
    proxy.stop().await?;
    let others = i64::from(evidence == Evidence::Header);
    assert_eq!(count(&run.db, "session")?, 1 + others, "{evidence:?}");
    assert_eq!(count(&run.db, "turn WHERE status='completed'")?, 2);
    assert_eq!(count(&run.db, "turn WHERE status='active'")?, others);
    assert_eq!(count(&run.db, "step WHERE kind='ToolResult'")?, 1);
    run.check_raw(&retained)?;
    check_result(&run, "first")?;
    Ok(run)
}

#[tokio::test]
async fn a_conversation_continues_on_another_listener_between_turns() -> Result<()> {
    timeout(Duration::from_secs(40), async {
        for evidence in [Evidence::History, Evidence::CallId, Evidence::Header] {
            let control = across_listeners(evidence, false).await?;
            compare(&control, &across_listeners(evidence, true).await?)?;
        }
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn a_bare_result_with_two_possible_calls_stays_unlinked() -> Result<()> {
    timeout(Duration::from_secs(20), async {
        for restart in [false, true] {
            let (mut run, mut proxy) = Run::start_routes(tempdir()?, false, 2).await?;
            for (route, prompt) in [(A, "first"), (B, "second")] {
                run.chat_at(&proxy, route, &history(prompt)[..2], None)
                    .await?
                    .tool(&run, prompt)
                    .await?;
            }
            let sessions = text_rows(&run, "SELECT session_id FROM session ORDER BY session_id")?;
            assert_eq!(sessions.len(), 2);
            let mut route = B;
            if restart {
                run.origins.reverse();
                route = A;
                proxy = run.restart(proxy, false, false).await?;
            }
            let id = run
                .chat_at(&proxy, route, &history("second")[3..4], None)
                .await?
                .reply(&run, "done", "identity")
                .await?;
            proxy.stop().await?;
            let (exchange, stage, kind, candidates): (String, String, String, String) =
                run.db.query_row(
                    "SELECT exchange_id,stage,kind,candidates_json FROM capture_issue",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                )?;
            assert_eq!(count(&run.db, "capture_issue")?, 1);
            assert_eq!(
                (stage.as_str(), kind.as_str()),
                ("correlation", "ambiguous")
            );
            assert_eq!(exchange, id);
            let mut candidates: Vec<String> = serde_json::from_str(&candidates)?;
            candidates.sort();
            assert_eq!(candidates, sessions);
            assert_eq!(count(&run.db, "step WHERE kind='ToolResult'")?, 1);
            assert_eq!(
                count(
                    &run.db,
                    "step WHERE kind='ToolResult' AND parent_id IS NULL"
                )?,
                1
            );
        }
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn a_carried_call_matches_equivalent_arguments() -> Result<()> {
    timeout(Duration::from_secs(10), async {
        let (run, proxy) = Run::start(tempdir()?, false).await?;
        let call = |id: &str, arguments: &str| {
            json!({"index":0,"id":id,"type":"function",
                   "function":{"name":"read","arguments":arguments}})
        };
        let mut stream = run.chat_at(&proxy, A, &[user("ask")], Some(CLIENT)).await?;
        stream.begin("identity").await?;
        let returned = call("original", r#"{"a":1,"b":2}"#);
        let delta = json!({"choices":[{"delta":{"tool_calls":[returned]}}]}).to_string();
        for frame in [&delta, FINISH, DONE] {
            stream.frame(frame).await?;
        }
        stream.finish(&run).await?;
        let carried = json!({"role":"assistant","content":null,"tool_calls":[
            call("renamed", r#"{ "b": 2, "a": 1 }"#),
            call("changed", r#"{"a":1,"b":3}"#),
        ]});
        run.chat_at(&proxy, A, &[user("ask"), carried], Some(CLIENT))
            .await?
            .reply(&run, "done", "identity")
            .await?;
        proxy.stop().await?;

        let mut stmt = run.db.prepare(
            "SELECT s.provider_id, s.direction, b.path FROM step s
             JOIN blob b ON b.hash=s.content_hash WHERE s.kind='ToolCall' ORDER BY s.rowid",
        )?;
        let calls = stmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get::<_, String>(2)?)))?
            .map(|row| {
                let (id, direction, path): (String, String, _) = row?;
                let content = std::fs::read_to_string(run.root().join("blobs").join(path))?;
                Ok((id, direction, content))
            })
            .collect::<Result<Vec<_>>>()?;
        let expected = [
            ("original", "response", "read\n{\"a\":1,\"b\":2}"),
            ("changed", "request", "read\n{\"a\":1,\"b\":3}"),
        ]
        .map(|(id, direction, content)| (id.into(), direction.into(), content.into()));
        assert_eq!(calls, expected);
        assert_eq!(count(&run.db, "session")?, 1);
        assert_eq!(count(&run.db, "capture_issue")?, 0);
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn a_store_can_gain_and_lose_a_listener_between_runs() -> Result<()> {
    timeout(Duration::from_secs(20), async {
        let control = across_listeners(Evidence::History, false).await?;
        let (mut run, mut proxy) = Run::start(tempdir()?, false).await?;
        let messages = history("first");
        run.chat(&proxy, &messages[..2], false)
            .await?
            .tool(&run, "first")
            .await?;
        run.origins.push(Origin::bind("openai").await?);
        proxy = run.restart(proxy, false, false).await?;
        run.chat(&proxy, &messages[..4], false)
            .await?
            .reply(&run, "done", "identity")
            .await?;
        // Only the new listener remains for the next turn.
        run.origins.remove(0);
        proxy = run.restart(proxy, true, false).await?;
        run.chat(&proxy, &messages, false)
            .await?
            .reply(&run, "next", "identity")
            .await?;
        proxy.stop().await?;
        check_result(&run, "first")?;
        compare(&control, &run)
    })
    .await?
}

const SUMMARY: &str = "## Goal\nCompact the history.";

async fn compaction(carried: &str, restart: bool) -> Result<Run> {
    const HARNESS: Option<&str> = Some("session_id: harness-1");
    const TURN: &str = "SELECT turn_id FROM turn WHERE kind='compaction'";
    const STEPS: &str = "SELECT json_array(s.step_id, s.exchange_id, s.kind, s.content_hash)
         FROM step s JOIN turn t USING(turn_id) WHERE t.kind='compaction' ORDER BY s.rowid";
    const OWNER: &str = "SELECT session_id FROM turn WHERE kind='compaction'
         UNION SELECT s.session_id FROM step s JOIN turn t USING(turn_id)
         WHERE t.kind='compaction'";
    const SESSIONS: &str = "SELECT session_id FROM session ORDER BY rowid";

    let (run, mut proxy) = Run::start_routes(tempdir()?, false, 2).await?;
    let opening = [
        user("the older talk"),
        json!({"role":"assistant","content":"its answer"}),
        user("start"),
    ];
    run.chat_at(&proxy, A, &opening, HARNESS)
        .await?
        .reply(&run, "the answer", "identity")
        .await?;
    let original = text_rows(&run, SESSIONS)?;
    assert_eq!(original.len(), 1);

    let prompt = "<conversation>\nthe older talk\n</conversation>\n\nUpdate the summary.";
    let id = run
        .chat_at(&proxy, B, &[user(prompt)], None)
        .await?
        .reply(&run, SUMMARY, "identity")
        .await?;
    let sessions = text_rows(&run, SESSIONS)?;
    assert_eq!(sessions.len(), 2);
    assert_eq!(text_rows(&run, OWNER)?, sessions[1..]);
    let evidence = || -> Result<_> {
        let inputs = format!(
            "SELECT inputs_json FROM parsed_change WHERE exchange_id='{id}' ORDER BY change_seq"
        );
        [TURN, STEPS, &inputs]
            .into_iter()
            .map(|sql| text_rows(&run, sql))
            .collect::<Result<Vec<_>>>()
    };
    let before = evidence()?;
    assert!(before.iter().all(|rows| !rows.is_empty()));
    if restart {
        proxy = run.restart(proxy, false, false).await?;
    }

    let summary = format!(
        "The conversation history before this point was compacted into the following summary:\n<summary>\n{carried}\n</summary>"
    );
    run.chat_at(&proxy, A, &[user(&summary), user("continue")], HARNESS)
        .await?
        .reply(&run, "ok", "identity")
        .await?;
    proxy.stop().await?;
    assert_eq!(evidence()?, before);
    if carried == SUMMARY {
        assert_eq!(text_rows(&run, SESSIONS)?, original);
        assert_eq!(text_rows(&run, OWNER)?, original);
        assert_eq!(
            text_rows(&run, "SELECT kind FROM turn ORDER BY seq")?,
            ["history", "work", "compaction", "history", "work"]
        );
        assert_eq!(
            text_rows(
                &run,
                "SELECT t.seq || ' ' || t.kind FROM step s JOIN turn t USING(turn_id)
                 WHERE s.kind='CompactionSummary' AND s.direction='request'"
            )?,
            ["3 history"]
        );
    } else {
        assert_eq!(text_rows(&run, SESSIONS)?, sessions);
        assert_eq!(text_rows(&run, OWNER)?, sessions[1..]);
    }
    Ok(run)
}

#[tokio::test]
async fn a_carried_summary_adopts_its_compaction_from_another_listener() -> Result<()> {
    timeout(Duration::from_secs(30), async {
        for carried in [SUMMARY, "something else"] {
            let control = compaction(carried, false).await?;
            compare(&control, &compaction(carried, true).await?)?;
        }
        Ok(())
    })
    .await?
}
