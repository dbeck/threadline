use super::routes::{text_rows, user};
use super::*;

const MESSAGES: &str = "/v1/messages";
const OPENAI: usize = 0;
const ANTHROPIC: usize = 1;

fn assistant(content: Value) -> Value {
    json!({"role":"assistant","content":content})
}

fn text(text: &str) -> Value {
    json!([{"type":"text","text":text}])
}

fn tool(id: &str, path: &str) -> Value {
    json!([
        {"type":"thinking","thinking":"plan","signature":"sig"},
        {"type":"text","text":"checking"},
        {"type":"tool_use","id":id,"name":"read","input":{"path":path}}
    ])
}

fn result(id: &str, output: &str) -> Value {
    json!({"role":"user","content":[{"type":"tool_result","tool_use_id":id,"content":output}]})
}

fn body(messages: &[Value]) -> Value {
    json!({"model":"m","max_tokens":8,"stream":true,"system":"guide","messages":messages})
}

fn created(messages: &[Value]) -> Value {
    let mut body = body(messages);
    body["thread"] = json!({"type":"create"});
    body
}

fn continued(previous: &str, messages: &[Value]) -> Value {
    json!({"model":"m","max_tokens":8,"stream":true,"messages":messages,
        "thread":{"type":"continue","previous_message_id":previous}})
}

fn started(id: &str) -> Value {
    json!({"type":"message_start","message":{"id":id,"type":"message","role":"assistant",
        "model":"claude-served","content":[],"usage":{"input_tokens":10,"output_tokens":1}}})
}

/// The start of a content block and its deltas, without its end.
fn block(index: usize, content: &Value) -> Vec<Value> {
    let mut start = content.clone();
    let deltas = match content["type"].as_str().unwrap() {
        "text" => {
            start["text"] = json!("");
            vec![json!({"type":"text_delta","text":content["text"]})]
        }
        "thinking" => {
            start["thinking"] = json!("");
            start["signature"] = json!("");
            vec![
                json!({"type":"thinking_delta","thinking":content["thinking"]}),
                json!({"type":"signature_delta","signature":content["signature"]}),
            ]
        }
        _ => {
            start["input"] = json!({});
            let input = content["input"].to_string();
            let (first, last) = input.split_at(input.len() / 2);
            vec![
                json!({"type":"input_json_delta","partial_json":first}),
                json!({"type":"input_json_delta","partial_json":last}),
            ]
        }
    };
    let mut events =
        vec![json!({"type":"content_block_start","index":index,"content_block":start})];
    for delta in deltas {
        events.push(json!({"type":"content_block_delta","index":index,"delta":delta}));
    }
    events
}

fn ended(index: usize) -> Value {
    json!({"type":"content_block_stop","index":index})
}

async fn answer(mut stream: Stream, run: &Run, id: &str, content: &Value) -> Result<String> {
    let blocks = content.as_array().unwrap();
    let called = blocks.iter().any(|block| block["type"] == "tool_use");
    let reason = if called { "tool_use" } else { "end_turn" };
    stream.begin("identity").await?;
    stream.event(&started(id)).await?;
    for (index, content) in blocks.iter().enumerate() {
        for event in block(index, content) {
            stream.event(&event).await?;
        }
        stream.event(&ended(index)).await?;
    }
    stream
        .event(
            &json!({"type":"message_delta","delta":{"stop_reason":reason},
                "usage":{"output_tokens":4}}),
        )
        .await?;
    stream.event(&json!({"type":"message_stop"})).await?;
    stream.finish(run).await
}

/// Requests with their replies, sent in order. The response IDs are `msg_1`,
/// `msg_2` and so on.
type Conversation = Vec<(Value, Value)>;

/// Work with a side request while its call is pending, then a compaction.
fn full_history() -> Conversation {
    let instruction = "CRITICAL: Respond with TEXT ONLY.\n\nYour task is to create a detailed \
        summary of the conversation so far.";
    let pending = [user("read it"), assistant(tool("call_1", "a"))];
    let finished = [&pending[..], &[result("call_1", "out")]].concat();
    let side = [&pending[..], &[user("[SUGGESTION MODE: next]")]].concat();
    let compaction = [&finished[..], &[assistant(text("done")), user(instruction)]].concat();
    vec![
        (body(&pending[..1]), tool("call_1", "a")),
        (body(&side), text("commit it")),
        (body(&finished), text("done")),
        (body(&compaction), text("<summary>\nAll done.\n</summary>")),
    ]
}

/// A thread with a tool call, then one whose earlier response is unknown.
fn threads() -> Conversation {
    vec![
        (created(&[user("read it")]), tool("call_1", "a")),
        (continued("msg_1", &[result("call_1", "out")]), text("done")),
        (continued("msg_2", &[user("again")]), text("next")),
        (
            continued("msg_missing", &[user("another prompt")]),
            text("ok"),
        ),
    ]
}

async fn recorded(conversation: Conversation, mode: Recording) -> Result<Run> {
    use Recording::*;
    let (run, mut proxy) = Run::start_protocols(tempdir()?, mode == Raw, &["anthropic"]).await?;
    let mut retained = Vec::new();
    let mut earlier = Vec::new();
    for (phase, (request, reply)) in conversation.iter().enumerate() {
        let request = request.to_string();
        let stream = Stream::open(&run, &proxy, MESSAGES, &request, false).await?;
        let id = answer(stream, &run, &format!("msg_{}", phase + 1), reply).await?;
        let steps = snapshot(&run.db)?.remove("step").unwrap();
        assert!(steps.starts_with(&earlier));
        earlier = steps;
        if mode == Raw || (mode == SwitchRaw && phase == 1) {
            retained.push(id);
        }
        run.check_raw(&retained)?;
        if matches!(mode, Restart | SwitchRaw) {
            let raw = mode == SwitchRaw && phase == 0;
            proxy = run.restart(proxy, phase % 2 == 1, raw).await?;
        }
    }
    proxy.stop().await?;
    Ok(run)
}

const TURNS: &str = "SELECT kind||':'||status FROM turn ORDER BY rowid";

#[tokio::test]
async fn side_requests_and_a_compaction_survive_restarts_and_retention_changes() -> Result<()> {
    timeout(Duration::from_secs(40), async {
        let control = recorded(full_history(), Recording::Continuous).await?;
        assert_eq!(count(&control.db, "session")?, 1);
        assert_eq!(
            text_rows(&control, TURNS)?,
            ["work:completed", "side:completed", "compaction:completed"]
        );
        for mode in [Recording::Raw, Recording::Restart, Recording::SwitchRaw] {
            compare(&control, &recorded(full_history(), mode).await?)?;
        }
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn threads_continue_after_restarts_and_retention_changes() -> Result<()> {
    timeout(Duration::from_secs(40), async {
        let control = recorded(threads(), Recording::Continuous).await?;
        assert_eq!(count(&control.db, "session")?, 2);
        assert_eq!(text_rows(&control, TURNS)?, ["work:completed"; 3]);
        assert_eq!(
            text_rows(&control, "SELECT kind FROM capture_issue")?,
            ["unresolved"]
        );
        for mode in [Recording::Raw, Recording::Restart, Recording::SwitchRaw] {
            compare_with_issues(&control, &recorded(threads(), mode).await?, 1)?;
        }
        Ok(())
    })
    .await?
}

/// Records with raw retention as given for each of the three runs, and stops
/// the first run during a block. Without a stop, only the first value applies.
async fn stopped_in_a_block(stop: bool, raw: [bool; 3]) -> Result<(Run, Option<String>)> {
    let (run, mut proxy) = Run::start_protocols(tempdir()?, raw[0], &["anthropic"]).await?;
    let mut retained = Vec::new();
    let content = tool("call_1", "a");
    let request = created(&[user("read it")]).to_string();
    let mut stopped = None;
    if stop {
        let mut stream = Stream::open(&run, &proxy, MESSAGES, &request, true).await?;
        stream.begin("identity").await?;
        stream.event(&started("msg_lost")).await?;
        for event in block(0, &content[0]) {
            stream.event(&event).await?;
        }
        stream.event(&ended(0)).await?;
        for event in block(1, &content[1]) {
            stream.event(&event).await?;
        }
        run.wait(&stream.id, "response_block").await?;
        proxy.child.kill().await?;
        proxy = run.launch(raw[1]).await?;
        assert_eq!(
            text_rows(&run, "SELECT kind FROM step WHERE direction='response'")?,
            ["Thinking"],
            "the block in progress is lost"
        );
        assert_eq!(
            text_rows(&run, "SELECT kind||':'||exchange_id FROM capture_issue")?,
            [format!("interrupted:{}", stream.id)]
        );
        if raw[0] {
            retained.push(stream.id.clone());
        }
        run.check_raw(&retained)?;
        stopped = Some(stream.id);
    }
    let stream = Stream::open(&run, &proxy, MESSAGES, &request, true).await?;
    let retried = answer(stream, &run, "msg_1", &content).await?;
    if stop {
        if raw[1] {
            retained.push(retried);
        }
        proxy = run.restart(proxy, false, raw[2]).await?;
    }
    let next = continued("msg_1", &[result("call_1", "out")]).to_string();
    let stream = Stream::open(&run, &proxy, MESSAGES, &next, true).await?;
    let last = answer(stream, &run, "msg_2", &text("done")).await?;
    proxy.stop().await?;
    if stop {
        if raw[2] {
            retained.push(last);
        }
        run.check_raw(&retained)?;
    }
    assert_eq!(text_rows(&run, TURNS)?, ["work:completed"]);
    assert_eq!(count(&run.db, "capture_issue")?, i64::from(stop));
    assert!(threadline_store::verify(run.root())?.problems.is_empty());
    Ok((run, stopped))
}

#[tokio::test]
async fn a_retry_completes_the_turn_after_a_stop_during_a_block() -> Result<()> {
    timeout(Duration::from_secs(20), async {
        let (control, _) = stopped_in_a_block(false, [false; 3]).await?;
        // The retry adds what an uninterrupted recording holds, except the
        // prompt, which the stopped request already stored.
        let steps = |run: &Run, filter: &str| {
            text_rows(
                run,
                &format!(
                    "SELECT json_array(s.kind, s.direction, s.content_hash, s.provider_id,
                                       s.response_id, s.total_tokens, parent.provider_id)
                     FROM step s LEFT JOIN step parent ON parent.step_id=s.parent_id
                     WHERE {filter} ORDER BY s.seq"
                ),
            )
        };
        for raw in [
            [false; 3],
            [true; 3],
            [false, true, false],
            [true, false, true],
        ] {
            let (run, stopped) = stopped_in_a_block(true, raw).await?;
            let stopped = stopped.unwrap();
            assert_eq!(
                steps(
                    &run,
                    &format!("s.exchange_id!='{stopped}' OR s.direction='request'")
                )?,
                steps(&control, "1")?,
                "{raw:?}"
            );
            let kept = format!("s.exchange_id='{stopped}' AND s.direction='response'");
            assert_eq!(
                steps(&run, &kept)?.len(),
                1,
                "only the finished block, {raw:?}"
            );
        }
        Ok(())
    })
    .await?
}

async fn across_protocols(restart: bool, header: Option<&str>) -> Result<Run> {
    let protocols = ["openai", "anthropic"];
    let (run, mut proxy) = Run::start_protocols(tempdir()?, false, &protocols).await?;
    let mut stream = run
        .chat_at(&proxy, OPENAI, &[user("hello")], header)
        .await?;
    stream.begin("identity").await?;
    // This reasoning is absent from later requests and does not affect matching.
    let reasoning = json!({"choices":[{"delta":{"reasoning_content":"plan"}}]});
    stream.frame(&reasoning.to_string()).await?;
    let reply = json!({"id":"response-1","model":"local-served",
        "choices":[{"delta":{"content":"hi"},"finish_reason":"stop"}],
        "usage":{"prompt_tokens":6,"completion_tokens":3,"total_tokens":9}});
    stream.frame(&reply.to_string()).await?;
    stream.frame(DONE).await?;
    stream.finish(&run).await?;
    if restart {
        proxy = run.restart(proxy, false, false).await?;
    }
    // Only the header can join a request that shares no history.
    let messages = if header.is_some() {
        vec![user("an unrelated opening")]
    } else {
        vec![
            json!({"role":"user","content":text("hello")}),
            assistant(text("hi")),
            json!({"role":"user","content":text("and more?")}),
        ]
    };
    let request = json!({"model":"m","messages":messages}).to_string();
    let stream = Stream::open_at(&run, &proxy, ANTHROPIC, MESSAGES, &request, header).await?;
    answer(stream, &run, "msg_1", &text("more")).await?;
    proxy.stop().await?;
    Ok(run)
}

#[tokio::test]
async fn a_conversation_continues_on_a_route_with_the_other_protocol() -> Result<()> {
    timeout(Duration::from_secs(20), async {
        for header in [None, Some(CLIENT)] {
            let control = across_protocols(false, header).await?;
            assert_eq!(count(&control.db, "session")?, 1, "{header:?}");
            assert_eq!(text_rows(&control, TURNS)?, ["work:completed"; 2]);
            assert_eq!(
                text_rows(
                    &control,
                    "SELECT t.seq||':'||s.kind||':'||COALESCE(s.served_model||':'||s.total_tokens,'')
                     FROM step s JOIN turn t USING(turn_id) WHERE s.kind!='UserContext'
                     ORDER BY t.seq, s.seq"
                )?,
                [
                    "0:UserMessage:",
                    "0:Thinking:local-served:9",
                    "0:Prose:local-served:9",
                    "1:UserMessage:",
                    "1:Prose:claude-served:14",
                ]
            );
            let session: String =
                control
                    .db
                    .query_row("SELECT session_id FROM session", [], |r| r.get(0))?;
            let args = ["session", "stats", "--session-id", &session];
            let stats = String::from_utf8(stdout(cli(control.root(), &args)))?;
            assert!(
                stats.ends_with(
                    "responses\t2\nresponses without usage\t0\nprompt tokens\t16\n\
                     completion tokens\t7\ntotal tokens\t23\nreasoning tokens\t-\n\
                     cached tokens\t-\ncache write tokens\t-\n\
                     model responses\tclaude-served\t1\nmodel responses\tlocal-served\t1\n"
                ),
                "{stats}"
            );
            compare(&control, &across_protocols(true, header).await?)?;
        }
        Ok(())
    })
    .await?
}

async fn equal_call_ids(carried: bool, restart: bool) -> Result<Run> {
    let protocols = ["openai", "anthropic"];
    let (run, mut proxy) = Run::start_protocols(tempdir()?, false, &protocols).await?;
    let local = history("first");
    let remote = [
        user("second"),
        assistant(json!([tool("call_1", "second")[2]])),
        result("call_1", "result second"),
    ];
    run.chat_at(&proxy, OPENAI, &local[..2], None)
        .await?
        .tool(&run, "first")
        .await?;
    let request = body(&remote[..1]).to_string();
    let stream = Stream::open_at(&run, &proxy, ANTHROPIC, MESSAGES, &request, None).await?;
    answer(stream, &run, "msg_1", &remote[1]["content"]).await?;
    if restart {
        proxy = run.restart(proxy, false, false).await?;
    }
    // Without the history, only the protocol tells the two calls apart.
    let (local, remote) = if carried {
        (&local[..4], &remote[..])
    } else {
        (&local[3..4], &remote[2..])
    };
    let request = body(remote).to_string();
    let stream = Stream::open_at(&run, &proxy, ANTHROPIC, MESSAGES, &request, None).await?;
    answer(stream, &run, "msg_2", &text("done")).await?;
    run.chat_at(&proxy, OPENAI, local, None)
        .await?
        .reply(&run, "done", "identity")
        .await?;
    proxy.stop().await?;
    Ok(run)
}

#[tokio::test]
async fn equal_call_ids_on_two_protocols_keep_their_own_results() -> Result<()> {
    timeout(Duration::from_secs(20), async {
        for carried in [true, false] {
            let control = equal_call_ids(carried, false).await?;
            assert_eq!(count(&control.db, "session")?, 2);
            assert_eq!(text_rows(&control, TURNS)?, ["work:completed"; 2]);
            assert_eq!(count(&control.db, "step WHERE kind='ToolResult'")?, 2);
            check_result(&control, "first")?;
            check_result(&control, "second")?;
            compare(&control, &equal_call_ids(carried, true).await?)?;
        }
        Ok(())
    })
    .await?
}

/// Alice moves to the Anthropic route while Bob waits there for the result of
/// a call with the same ID, tool and arguments as her finished call.
async fn switched_beside_an_equal_call(restart: bool) -> Result<Run> {
    let protocols = ["openai", "anthropic"];
    let (run, mut proxy) = Run::start_protocols(tempdir()?, false, &protocols).await?;
    let local = history("Alice");
    run.chat_at(&proxy, OPENAI, &local[..2], None)
        .await?
        .tool(&run, "Alice")
        .await?;
    run.chat_at(&proxy, OPENAI, &local[..4], None)
        .await?
        .reply(&run, "done", "identity")
        .await?;
    let call = json!([tool("call_1", "Alice")[2]]);
    let mut bob = vec![user("Bob"), assistant(call.clone())];
    let request = body(&bob[..1]).to_string();
    let stream = Stream::open_at(&run, &proxy, ANTHROPIC, MESSAGES, &request, None).await?;
    answer(stream, &run, "msg_bob1", &call).await?;
    if restart {
        proxy = run.restart(proxy, false, false).await?;
    }
    let alice = [
        user("Alice"),
        assistant(json!([text("checking")[0], call[0]])),
        result("call_1", "result Alice"),
        assistant(text("done")),
        user("more"),
    ];
    let request = body(&alice).to_string();
    let stream = Stream::open_at(&run, &proxy, ANTHROPIC, MESSAGES, &request, None).await?;
    answer(stream, &run, "msg_alice", &text("next")).await?;
    assert_eq!(
        text_rows(&run, TURNS)?,
        ["work:completed", "work:active", "work:completed"]
    );
    bob.push(result("call_1", "result Bob"));
    let request = body(&bob).to_string();
    let stream = Stream::open_at(&run, &proxy, ANTHROPIC, MESSAGES, &request, None).await?;
    answer(stream, &run, "msg_bob2", &text("done")).await?;
    proxy.stop().await?;
    Ok(run)
}

#[tokio::test]
async fn a_client_that_switches_protocols_does_not_join_an_equal_call() -> Result<()> {
    timeout(Duration::from_secs(20), async {
        let control = switched_beside_an_equal_call(false).await?;
        let mut stmt = control.db.prepare(
            "SELECT z.rowid, t.seq, t.status, s.kind, parent.exchange_id=first.exchange_id, b.path
             FROM step s JOIN session z USING(session_id) JOIN turn t USING(turn_id)
             JOIN blob b ON b.hash=s.content_hash
             LEFT JOIN step parent ON parent.step_id=s.parent_id
             LEFT JOIN step first ON first.turn_id=t.turn_id AND first.kind='UserMessage'
             WHERE s.kind IN ('UserMessage','ToolResult','Prose') ORDER BY z.rowid, t.seq, s.seq",
        )?;
        let steps = stmt
            .query_map([], |row| {
                let linked: Option<bool> = row.get(4)?;
                Ok((
                    format!(
                        "{} {} {} {}{}",
                        row.get::<_, i64>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                        if linked == Some(true) { " linked" } else { "" }
                    ),
                    row.get::<_, String>(5)?,
                ))
            })?
            .map(|row| {
                let (step, path) = row?;
                let content = std::fs::read_to_string(control.root().join("blobs").join(path))?;
                Ok(format!("{step}: {content}"))
            })
            .collect::<Result<Vec<_>>>()?;
        assert_eq!(
            steps,
            [
                "1 0 completed UserMessage: Alice",
                "1 0 completed Prose: checking",
                "1 0 completed ToolResult linked: result Alice",
                "1 0 completed Prose: done",
                "1 1 completed UserMessage: more",
                "1 1 completed Prose: next",
                "2 0 completed UserMessage: Bob",
                "2 0 completed ToolResult linked: result Bob",
                "2 0 completed Prose: done",
            ]
        );
        compare(&control, &switched_beside_an_equal_call(true).await?)
    })
    .await?
}

/// One conversation in both protocols, below a base path and with queries.
/// `routes` names the listener of each protocol.
async fn below_a_base_path(
    protocols: &[&'static str],
    routes: [usize; 2],
    restart: bool,
) -> Result<Run> {
    let (run, mut proxy) = Run::start_protocols(tempdir()?, false, protocols).await?;
    let [openai, anthropic] = routes;
    let local = history("first");
    for sent in [2, 4] {
        let request = json!({"model":"test","stream":true,"messages":&local[..sent]}).to_string();
        let path = "/api/v1/chat/completions?then=/v1/messages";
        let stream = Stream::open_at(&run, &proxy, openai, path, &request, None).await?;
        if sent == 2 {
            stream.tool(&run, "first").await?;
        } else {
            stream.reply(&run, "done", "identity").await?;
        }
        if restart {
            proxy = run.restart(proxy, false, false).await?;
        }
    }
    let request = body(&[
        user("first"),
        assistant(json!([text("checking")[0], tool("call_1", "first")[2]])),
        result("call_1", "result first"),
        assistant(text("done")),
        user("more"),
    ])
    .to_string();
    let path = "/api/v1/messages?then=/messages/count_tokens";
    let stream = Stream::open_at(&run, &proxy, anthropic, path, &request, None).await?;
    answer(stream, &run, "msg_1", &text("next")).await?;
    proxy.stop().await?;
    assert_eq!(count(&run.db, "session")?, 1);
    assert_eq!(text_rows(&run, TURNS)?, ["work:completed"; 2]);
    assert_eq!(
        text_rows(
            &run,
            "SELECT input.value ->> 'protocol' FROM parsed_change, json_each(inputs_json) input
             WHERE input.value ->> 'kind'='exchange_started' ORDER BY change_seq"
        )?,
        ["openai", "openai", "anthropic"]
    );
    Ok(run)
}

#[tokio::test]
async fn automatic_routes_store_what_explicit_routes_store() -> Result<()> {
    timeout(Duration::from_secs(20), async {
        let control = below_a_base_path(&["openai", "anthropic"], [0, 1], false).await?;
        for (protocols, routes, restart) in [
            (&["auto", "auto"][..], [0, 1], false),
            (&["", ""], [0, 1], false),
            (&["auto"], [0, 0], false),
            (&["auto"], [0, 0], true),
        ] {
            compare(
                &control,
                &below_a_base_path(protocols, routes, restart).await?,
            )?;
        }
        Ok(())
    })
    .await?
}

/// An OpenAI answer without a closing tag, then a prompt that carries it on the
/// next listener.
async fn always_across(
    protocol: &'static str,
    restart: bool,
    header: Option<&str>,
) -> Result<Vec<String>> {
    let protocols = ["openai", protocol];
    let (run, mut proxy) = Run::start_mode(tempdir()?, false, &protocols, Some("always")).await?;
    run.chat_at(&proxy, OPENAI, &[user("hello")], header)
        .await?
        .reply(&run, "plan", "identity")
        .await?;
    if restart {
        proxy = run.restart(proxy, false, false).await?;
    }
    let messages = [user("hello"), assistant(json!("plan")), user("next")];
    if protocol == "openai" {
        run.chat_at(&proxy, 1, &messages, header)
            .await?
            .reply(&run, "done</think>answer", "identity")
            .await?;
    } else {
        let request = body(&messages).to_string();
        let stream = Stream::open_at(&run, &proxy, 1, MESSAGES, &request, header).await?;
        answer(stream, &run, "msg_1", &text("answer")).await?;
    }
    proxy.stop().await?;
    assert_eq!(count(&run.db, "capture_issue")?, 0);
    let mut stmt = run.db.prepare(
        "SELECT z.rowid || '.' || t.seq || ' ' || t.kind || ' ' || s.direction || ' ' || s.kind,
                b.path
         FROM step s JOIN session z USING(session_id) JOIN turn t USING(turn_id)
         JOIN blob b ON b.hash=s.content_hash
         WHERE s.kind != 'UserContext' ORDER BY s.rowid",
    )?;
    let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
    rows.map(|row| {
        let (step, path): (String, String) = row?;
        let content = std::fs::read_to_string(run.root().join("blobs").join(path))?;
        Ok(format!("{step}: {content}"))
    })
    .collect()
}

#[tokio::test]
async fn always_matches_between_openai_routes_but_not_on_an_anthropic_route() -> Result<()> {
    timeout(Duration::from_secs(20), async {
        for header in [None, Some(CLIENT)] {
            for restart in [false, true] {
                assert_eq!(
                    always_across("openai", restart, header).await?,
                    [
                        "1.0 work request UserMessage: hello",
                        "1.0 work response InlineThinking: plan",
                        "1.1 work request UserMessage: next",
                        "1.1 work response InlineThinking: done",
                        "1.1 work response Prose: answer",
                    ]
                );
                let expected: &[&str] = if header.is_some() {
                    &[
                        "1.0 work request UserMessage: hello",
                        "1.0 work response InlineThinking: plan",
                        "1.1 history request Prose: plan",
                        "1.2 work request UserMessage: next",
                        "1.2 work response Prose: answer",
                    ]
                } else {
                    &[
                        "1.0 work request UserMessage: hello",
                        "1.0 work response InlineThinking: plan",
                        "2.0 history request UserMessage: hello",
                        "2.0 history request Prose: plan",
                        "2.1 work request UserMessage: next",
                        "2.1 work response Prose: answer",
                    ]
                };
                assert_eq!(always_across("anthropic", restart, header).await?, expected);
            }
        }
        Ok(())
    })
    .await?
}
