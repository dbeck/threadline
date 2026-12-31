use super::routes::user;
use super::*;

const MESSAGES: &str = "/v1/messages";

fn stats(run: &Run, args: &[&str]) -> Result<String> {
    let all = String::from_utf8(stdout(cli(run.root(), args)))?;
    let usage = all.find("responses\t").context("no usage")?;
    Ok(all[usage..].to_owned())
}

/// Statistics of the session that sent `client` as its identity.
fn session_stats(run: &Run, client: &str) -> Result<String> {
    let id: String = run.db.query_row(
        "SELECT session_id FROM session WHERE harness_id=?1",
        [client],
        |r| r.get(0),
    )?;
    stats(run, &["session", "stats", "--session-id", &id])
}

async fn request(run: &Run, proxy: &Proxy, route: usize, client: &str) -> Result<Stream> {
    let path = [CHAT, MESSAGES][route];
    let body = json!({"model":"m","max_tokens":8,"stream":true,"messages":[user(client)]});
    let header = format!("X-Session-Id: {client}");
    let mut stream =
        Stream::open_at(run, proxy, route, path, &body.to_string(), Some(&header)).await?;
    stream.begin("identity").await?;
    Ok(stream)
}

#[tokio::test]
async fn statistics_cover_interrupted_responses_and_cache_writes_by_duration() -> Result<()> {
    timeout(Duration::from_secs(20), async {
        let protocols = ["openai", "anthropic"];
        let (run, proxy) = Run::start_protocols(tempdir()?, false, &protocols).await?;

        // The stream ends without a finish reason or [DONE].
        let mut stream = request(&run, &proxy, 0, "interrupted").await?;
        let part = json!({"model":"local","choices":[{"delta":{"content":"par"}}],
            "usage":{"prompt_tokens":10,"completion_tokens":1}});
        stream.frame(&part.to_string()).await?;
        let id = stream.end(&run).await?;
        let outcome: String = run.db.query_row(
            "SELECT input.value ->> 'outcome' FROM parsed_change, json_each(inputs_json) input
             WHERE exchange_id=?1 AND input.value ->> 'kind'='response_complete'",
            [&id],
            |r| r.get(0),
        )?;
        assert_eq!(outcome, "incomplete");

        let mut stream = request(&run, &proxy, 0, "openai").await?;
        let reply = json!({"model":"local",
            "choices":[{"delta":{"content":"ok"},"finish_reason":"stop"}],
            "usage":{"cache_write_5m_tokens":60,"cache_write_1h_tokens":40}});
        stream.frame(&reply.to_string()).await?;
        stream.frame(DONE).await?;
        stream.finish(&run).await?;

        let mut stream = request(&run, &proxy, 1, "anthropic").await?;
        for event in [
            json!({"type":"message_start","message":{"id":"msg_1","type":"message",
                "role":"assistant","model":"","content":[],"usage":{"cache_creation":{
                    "ephemeral_5m_input_tokens":6,"ephemeral_1h_input_tokens":4}}}}),
            json!({"type":"content_block_start","index":0,
                "content_block":{"type":"text","text":""}}),
            json!({"type":"content_block_delta","index":0,
                "delta":{"type":"text_delta","text":"ok"}}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"message_delta","delta":{"stop_reason":"end_turn"}}),
            json!({"type":"message_stop"}),
        ] {
            stream.event(&event).await?;
        }
        stream.finish(&run).await?;
        proxy.stop().await?;

        let expected = |responses: i64, tokens: [&str; 4], models: &str| {
            let [prompt, completion, total, cache_write] = tokens;
            format!(
                "responses\t{responses}\nresponses without usage\t0\nprompt tokens\t{prompt}\n\
                 completion tokens\t{completion}\ntotal tokens\t{total}\nreasoning tokens\t-\n\
                 cached tokens\t-\ncache write tokens\t{cache_write}\n{models}"
            )
        };
        let local = "model responses\tlocal\t1\n";
        let unnamed = "model responses\t-\t1\n";
        assert_eq!(
            session_stats(&run, "interrupted")?,
            expected(1, ["10", "1", "11", "-"], local)
        );
        assert_eq!(
            session_stats(&run, "openai")?,
            expected(1, ["-", "-", "-", "100"], local)
        );
        assert_eq!(
            session_stats(&run, "anthropic")?,
            expected(1, ["-", "-", "-", "10"], unnamed)
        );
        assert_eq!(
            stats(&run, &["store", "stats"])?,
            expected(
                3,
                ["10", "1", "11", "110"],
                "model responses\tlocal\t2\nmodel responses\t-\t1\n"
            )
        );
        Ok(())
    })
    .await?
}
