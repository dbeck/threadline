#![cfg(unix)]

use std::fs::{self, File};
use std::future::Future;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result};
use serde_json::{Value, json};
use tempfile::{TempDir, tempdir};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::Command;
use tokio::time::{sleep, timeout};

#[allow(dead_code)]
#[path = "common/browser.rs"]
mod browser;
#[allow(dead_code)]
#[path = "common/proxy.rs"]
mod proxy;

use browser::exchange;
use proxy::{BIN, Proxy, headers, peer, request_at};

const CHAT: &str = "/v1/chat/completions";
const MESSAGES: &str = "/v1/messages";

/// Logs every event with its text, or the status of its turn.
const EVENTS: &str = r#"
fn on_model_event(event) {
    let detail = if event.type == "step_completed" {
        let text = if "content_ref" in event { content(event.content_ref) } else { "" };
        `${event.seq} ${event.kind} ${text}`
    } else if event.type == "session_completed" {
        ""
    } else {
        `${event.seq} ${event.kind} ${event.status}`
    };
    log("info", `| ${event.type} ${detail}`);
}
"#;

const DIAGNOSTICS: &str = include_str!("../../../scripts/diagnostics.rhai");

struct Run {
    dir: TempDir,
    origin: TcpListener,
    scripts: Vec<PathBuf>,
}

impl Run {
    async fn new(scripts: &[(&str, &str)]) -> Result<Self> {
        let dir = tempdir()?;
        let mut paths = Vec::new();
        for (name, source) in scripts {
            let path = dir.path().join(name);
            fs::write(&path, source)?;
            paths.push(path);
        }
        Ok(Self {
            dir,
            origin: TcpListener::bind("127.0.0.1:0").await?,
            scripts: paths,
        })
    }

    async fn launch(&self) -> Result<Proxy> {
        let mut cmd = Command::new(BIN);
        cmd.arg("--store").arg(self.dir.path().join("store"));
        let route = format!("127.0.0.1:0=http://{}", self.origin.local_addr()?);
        cmd.args(["proxy", "--route", &route]);
        for script in &self.scripts {
            cmd.arg("--script").arg(script);
        }
        cmd.env("NO_COLOR", "1").env_remove("RUST_LOG");
        let log = File::options()
            .create(true)
            .append(true)
            .open(self.dir.path().join("log"))?;
        Ok(Proxy::launch(cmd.stdout(log), 1, false).await?.0)
    }

    async fn send(&self, proxy: &Proxy, path: &str, request: &Value, answer: &Value) -> Result<()> {
        let (request, answer) = (request.to_string(), answer.to_string());
        exchange(proxy.addresses[0], &self.origin, path, &request, &answer).await
    }

    /// The provider sends the start of an answer and closes the connection.
    async fn break_off(&self, proxy: &Proxy, request: &Value, text: &str) -> Result<()> {
        let request = request.to_string();
        let wire = format!(
            "POST {CHAT} HTTP/1.1\r\nHost: local\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n{request}",
            request.len()
        );
        let mut client = request_at(proxy.addresses[0], wire.as_bytes()).await?;
        let mut upstream = peer(&self.origin).await?;
        upstream.read_exact(&mut vec![0; request.len()]).await?;
        let frame = json!({"choices":[{"delta":{"content":text}}]});
        let reply = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: 9999\r\n\r\n\
             data: {frame}\n\n"
        );
        upstream.write_all(reply.as_bytes()).await?;
        drop(upstream);
        // The client sees the same broken body.
        let _ = client.read_to_end(&mut Vec::new()).await;
        Ok(())
    }

    fn log(&self) -> Result<String> {
        Ok(fs::read_to_string(self.dir.path().join("log"))?)
    }

    /// Waits until `text` was logged `count` times and returns the whole log.
    async fn wait(&self, text: &str, count: usize) -> Result<String> {
        let found = timeout(Duration::from_secs(10), async {
            loop {
                let log = self.log()?;
                if log.matches(text).count() >= count {
                    return anyhow::Ok(log);
                }
                sleep(Duration::from_millis(5)).await;
            }
        });
        found
            .await
            .with_context(|| format!("{text} x{count} in {}", self.log().unwrap_or_default()))?
    }
}

/// What the scripts logged after the marker, without the script name.
fn logged(log: &str) -> Vec<&str> {
    log.lines()
        .filter_map(|line| line.split_once("| ")?.1.split(" script=").next())
        .map(str::trim_end)
        .collect()
}

fn chat(messages: &[(&str, &str)]) -> Value {
    json!({"prompt_cache_key": "client", "messages": roles(messages)})
}

fn roles(messages: &[(&str, &str)]) -> Vec<Value> {
    messages
        .iter()
        .map(|(role, content)| json!({"role": role, "content": content}))
        .collect()
}

fn stop(text: &str) -> Value {
    json!({"choices": [{"message": {"content": text}, "finish_reason": "stop"}]})
}

async fn within<T>(test: impl Future<Output = Result<T>>) -> Result<T> {
    timeout(Duration::from_secs(30), test).await?
}

#[tokio::test]
async fn events_follow_the_model_and_a_restart_repeats_none() -> Result<()> {
    within(async {
        let run = Run::new(&[("events.rhai", EVENTS)]).await?;
        let proxy = run.launch().await?;
        let mut messages = vec![("system", "guide"), ("user", "repeat")];
        run.send(&proxy, CHAT, &chat(&messages), &stop("answer"))
            .await?;
        messages.extend([("assistant", "answer"), ("user", "repeat")]);
        run.send(&proxy, CHAT, &chat(&messages), &stop("answer"))
            .await?;
        run.wait("turn_completed", 2).await?;
        proxy.stop().await?;

        let proxy = run.launch().await?;
        messages.extend([("assistant", "answer"), ("user", "last")]);
        run.send(&proxy, CHAT, &chat(&messages), &stop("end"))
            .await?;
        let log = run.wait("turn_completed", 3).await?;
        proxy.stop().await?;
        assert_eq!(
            logged(&log),
            [
                "step_completed 0 UserContext",
                "step_completed 1 UserMessage repeat",
                "step_completed 2 Prose answer",
                "turn_completed 0 work completed",
                "step_completed 0 UserContext",
                "step_completed 1 UserMessage repeat",
                "step_completed 2 Prose answer",
                "turn_completed 1 work completed",
                "step_completed 0 UserContext",
                "step_completed 1 UserMessage last",
                "step_completed 2 Prose end",
                "turn_completed 2 work completed",
            ]
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_retry_completes_the_turn_and_a_new_message_terminates_it() -> Result<()> {
    within(async {
        let run = Run::new(&[("events.rhai", EVENTS)]).await?;
        let proxy = run.launch().await?;
        let mut messages = vec![("user", "work")];
        run.break_off(&proxy, &chat(&messages), "partial").await?;
        run.wait("Prose partial", 1).await?;
        run.send(&proxy, CHAT, &chat(&messages), &stop("done"))
            .await?;
        run.wait("turn_completed", 1).await?;
        messages.extend([("assistant", "done"), ("user", "one")]);
        run.break_off(&proxy, &chat(&messages), "unfinished")
            .await?;
        run.wait("Prose unfinished", 1).await?;
        messages.push(("user", "next"));
        run.send(&proxy, CHAT, &chat(&messages), &stop("answer"))
            .await?;
        let log = run.wait("turn_completed", 2).await?;
        proxy.stop().await?;
        assert_eq!(
            logged(&log),
            [
                "step_completed 0 UserContext",
                "step_completed 1 UserMessage work",
                "step_completed 2 Prose partial",
                "step_completed 3 Prose done",
                "turn_completed 0 work completed",
                "step_completed 0 UserContext",
                "step_completed 1 UserMessage one",
                "step_completed 2 Prose unfinished",
                "turn_terminated 1 work terminated",
                "step_completed 0 UserContext",
                "step_completed 1 UserMessage next",
                "step_completed 2 Prose answer",
                "turn_completed 2 work completed",
            ]
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_changed_history_completes_the_old_session() -> Result<()> {
    within(async {
        let run = Run::new(&[("events.rhai", EVENTS)]).await?;
        let proxy = run.launch().await?;
        // Both requests use one connection, and the provider rejects them.
        let mut client = BufReader::new(TcpStream::connect(proxy.addresses[0]).await?);
        for messages in [
            [("user", "one"), ("assistant", "two")],
            [("user", "one"), ("user", "different")],
        ] {
            let request = json!({"messages": roles(&messages)}).to_string();
            let wire = format!(
                "POST {CHAT} HTTP/1.1\r\nHost: local\r\nContent-Type: application/json\r\n\
                 Content-Length: {}\r\n\r\n{request}",
                request.len()
            );
            client.write_all(wire.as_bytes()).await?;
            let mut upstream = peer(&run.origin).await?;
            upstream.read_exact(&mut vec![0; request.len()]).await?;
            let reply = "HTTP/1.1 500 Error\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
            upstream.write_all(reply.as_bytes()).await?;
            headers(&mut client).await?;
        }
        let log = run.wait("UserMessage different", 1).await?;
        proxy.stop().await?;
        assert_eq!(
            logged(&log),
            [
                "step_completed 0 UserContext",
                "step_completed 1 UserMessage one",
                "step_completed 2 Prose two",
                "turn_terminated 0 work terminated",
                "session_completed",
                "step_completed 0 UserContext",
                "step_completed 0 UserMessage one",
                "step_completed 1 UserMessage different",
            ]
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_side_turn_is_corrected_before_the_next_steps() -> Result<()> {
    within(async {
        let run = Run::new(&[("events.rhai", EVENTS)]).await?;
        let proxy = run.launch().await?;
        let base = [("user", "work"), ("assistant", "summary")];
        for (last, answer) in [
            (None, "summary"),
            (Some("aside"), "hint"),
            (Some("next"), "done"),
        ] {
            let messages = match last {
                None => roles(&base[..1]),
                Some(last) => roles(&[base[0], base[1], ("user", last)]),
            };
            let request = json!({"model": "m", "max_tokens": 9, "messages": messages});
            let answer = json!({
                "type": "message", "role": "assistant", "stop_reason": "end_turn",
                "content": [{"type": "text", "text": answer}]
            });
            run.send(&proxy, MESSAGES, &request, &answer).await?;
        }
        let log = run.wait("turn_completed", 3).await?;
        proxy.stop().await?;
        assert_eq!(
            logged(&log),
            [
                "step_completed 0 UserContext",
                "step_completed 1 UserMessage work",
                "step_completed 2 Prose summary",
                "turn_completed 0 work completed",
                "step_completed 0 UserContext",
                "step_completed 1 UserMessage aside",
                "step_completed 2 Prose hint",
                "turn_completed 1 work completed",
                "turn_updated 1 side completed",
                "step_completed 0 UserContext",
                "step_completed 1 UserMessage next",
                "step_completed 2 Prose done",
                "turn_completed 2 work completed",
            ]
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_tool_result_with_tags_stays_one_step() -> Result<()> {
    within(async {
        let run = Run::new(&[("events.rhai", EVENTS)]).await?;
        let proxy = run.launch().await?;
        let result = "before <think>...</think> after <summary>also text</summary>";
        let request = json!({"messages": [
            {"role": "user", "content": "list"},
            {"role": "assistant", "tool_calls": [{
                "id": "call_1", "type": "function",
                "function": {"name": "bash", "arguments": "{}"}
            }]},
            {"role": "tool", "content": result, "tool_call_id": "call_1"}
        ]});
        run.send(&proxy, CHAT, &request, &stop("the answer"))
            .await?;
        let log = run.wait("turn_completed", 1).await?;
        proxy.stop().await?;
        let result = format!("step_completed 3 ToolResult {result}");
        let events = logged(&log);
        assert_eq!(events.len(), 6, "{events:?}");
        assert_eq!(events[3], result);
        assert!(!log.contains("InlineThinking"), "{log}");
        Ok(())
    })
    .await
}

const QUERIES: &str = r#"
fn show(name, value) { log("info", `| ${name}: ${value}`); }

fn fails(reference, reason) {
    try {
        content(reference);
        show("read", reference);
    } catch (err) {
        show("error", err.to_string().contains(reason));
    }
}

fn on_turn_completed(turn) {
    if turn.seq == 0 { return; }
    show("turn event", turn.keys());
    show("same turn", turn_by_id(turn.turn_id).started_ts_us == turn.started_ts_us);
    show("turns", session_turns(turn.session_id).map(|t| `${t.seq} ${t.status} ${t.end_reason}`));
    let steps = turn_steps(turn.turn_id);
    show("steps", steps.map(|s| `${s.seq} ${s.kind}`));
    show("turn step", steps[2].keys());

    let answer = step_by_id(steps[2].step_id);
    show("step", answer.keys());
    show("answer", [answer.served_model, answer.prompt_tokens, answer.parent_id, content(answer.content_ref)]);

    let session = session_by_id(turn.session_id);
    show("session", session.keys());
    show("harness", [session.harness_id, session.group_session_id]);

    let opening = steps[0].step_id;
    let sections = step_sections(opening);
    show("sections", sections.map(|s| `${s.position} ${s.kind} ${content(s.content_ref)}`));
    show("step section", sections[0].keys());
    show("section", section_by_id(sections[0].section_id).keys());
    let entries = context_entries(opening);
    show("entries", entries.map(|e| `${e.position} ${e.kind} ${content(step_by_id(e.target_id).content_ref)}`));
    show("entry", entries[0].keys());
    show("owner", entries[0].step_id == opening);
    show("none", [step_sections(steps[1].step_id).len, context_entries(steps[1].step_id).len, session_turns("absent").len]);

    let parts = answer.content_ref.split(":");
    let other = step_by_id(steps[1].step_id);
    let none = "no indexed content matches";
    fails(`$Thinking:${parts[1]}:${parts[2]}`, none);
    fails(`${parts[0]}:${other.step_id}:${parts[2]}`, none);
    fails(`${parts[0]}:${parts[1]}:${other.content_hash}`, none);
    fails(answer.step_id, "expected a step or section reference");
    try { step_by_id("absent"); } catch (err) { show("missing", err.to_string().contains("absent")); }
    log("info", "queries done");
}
"#;

#[tokio::test]
async fn queries_read_rows_and_content_and_check_references() -> Result<()> {
    within(async {
        let run = Run::new(&[("queries.rhai", QUERIES)]).await?;
        let proxy = run.launch().await?;
        let mut messages = vec![("system", "guide"), ("user", "first")];
        let answer = |text| {
            let mut answer = stop(text);
            answer["model"] = json!("served");
            answer["usage"] =
                json!({"prompt_tokens": 6, "completion_tokens": 3, "total_tokens": 9});
            answer
        };
        run.send(&proxy, CHAT, &chat(&messages), &answer("one"))
            .await?;
        messages.extend([("assistant", "one"), ("user", "second")]);
        run.send(&proxy, CHAT, &chat(&messages), &answer("two"))
            .await?;
        let log = run.wait("queries done", 1).await?;
        proxy.stop().await?;
        assert!(!log.contains("ERROR") && !log.contains("WARN"), "{log}");

        let turn = "ended_ts_us, kind, seq, session_id, started_ts_us, status, turn_id";
        let step = "bytes, cache_write_1h_tokens, cache_write_5m_tokens, cache_write_tokens, \
                    cached_tokens, call_id, completion_tokens, content_hash, content_ref, \
                    direction, finish_reason, kind, lb_request_id, parent_id, position, \
                    prompt_tokens, provenance, provider_id, provider_index, \
                    provider_receive_time, provider_request_id, provider_type, \
                    reasoning_tokens, requested_model, response_created, response_id, \
                    retry_count, sdk_fingerprint, seq, served_model, session_id, step_id, \
                    total_tokens, ts_us, turn_id, user_agent";
        let expected = [
            format!("turn event: [end_reason, {}, type]", turn.replace("kind", "event_id, kind")),
            "same turn: true".into(),
            "turns: [0 completed stop, 1 completed stop]".into(),
            "steps: [0 UserContext, 1 UserMessage, 2 Prose]".into(),
            "turn step: [content_ref, kind, seq, step_id]".into(),
            format!("step: [{step}]"),
            "answer: [served, 6, , two]".into(),
            "session: [cache_retention, group_account_uuid, group_device_id, \
             group_session_id, harness_id, harness_role, last_ts_us, session_id, started_ts_us]"
                .into(),
            "harness: [client, ]".into(),
            "sections: [0 SystemPrompt guide]".into(),
            "step section: [content_ref, kind, position, section_id]".into(),
            "section: [bytes, content_hash, kind, parent_id, position, section_id, step_id]".into(),
            "entries: [1 UserMessage first, 2 Prose one]".into(),
            "entry: [content_hash, context_entry_id, kind, position, provenance, step_id, target_id]"
                .into(),
            "owner: true".into(),
            "none: [0, 0, 0]".into(),
            "error: true".into(),
            "error: true".into(),
            "error: true".into(),
            "error: true".into(),
            "missing: true".into(),
        ];
        let plain = log.replace('"', "").replace("()", "");
        let actual = logged(&plain);
        for (actual, expected) in actual.iter().zip(&expected) {
            assert_eq!(actual, expected);
        }
        assert_eq!(actual.len(), expected.len());
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_failing_script_does_not_affect_the_others_or_the_recording() -> Result<()> {
    within(async {
        let throwing = r#"
fn on_step_completed(step) { if step.kind == "UserContext" { throw "boom"; } }
fn on_turn_completed(turn) { log("info", "| before turn_completed"); }
fn on_model_event(event) { log("info", `| after ${event.type}`); }
"#;
        let run = Run::new(&[
            ("syntax.rhai", "fn on_step_completed(step) {"),
            ("top.rhai", "throw \"at the top\";"),
            ("throwing.rhai", throwing),
            ("events.rhai", EVENTS),
        ])
        .await?;
        let proxy = run.launch().await?;
        run.send(&proxy, CHAT, &chat(&[("user", "hi")]), &stop("answer"))
            .await?;
        run.wait("| turn_completed", 1).await?;
        run.wait("| after turn_completed", 1).await?;
        let log = run.wait("model script failed to load", 2).await?;
        proxy.stop().await?;

        let failed: Vec<_> = log
            .lines()
            .filter(|line| line.contains("ERROR") && line.contains("model script failed to load"))
            .collect();
        assert_eq!(failed.len(), 2, "{log}");
        assert!(failed.iter().any(|line| line.contains("syntax.rhai:model")));
        assert!(failed.iter().any(|line| line.contains("at the top")));
        let errors: Vec<_> = log
            .lines()
            .filter(|line| line.contains("model handler error"))
            .collect();
        assert_eq!(errors.len(), 1, "{log}");
        for part in [
            "throwing.rhai:model",
            "step_completed:",
            "on_step_completed",
            "boom",
        ] {
            assert!(errors[0].contains(part), "{}", errors[0]);
        }
        let position = |text| {
            assert_eq!(log.matches(text).count(), 1, "{log}");
            log.find(text)
        };
        assert!(position("| before turn_completed") < position("| after turn_completed"));
        assert_eq!(log.matches("| after step_completed").count(), 3);
        assert_eq!(log.matches("| step_completed").count(), 3);
        let verified = threadline_store::verify(run.dir.path().join("store"))?;
        assert!(verified.problems.is_empty());
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_turn_event_does_not_depend_on_token_counts() -> Result<()> {
    within(async {
        let script = r#"
fn on_turn_completed(turn) {
    let same = turn_by_id(turn.turn_id);
    log("info", `| ${turn.status} ${same.turn_id == turn.turn_id}`);
}
"#;
        let run = Run::new(&[("turn.rhai", script)]).await?;
        let proxy = run.launch().await?;
        // The sum of these counts is too large for the browser's statistics.
        let mut answer = stop("answer");
        answer["usage"] = json!({"prompt_tokens": i64::MAX, "completion_tokens": 1});
        run.send(&proxy, CHAT, &chat(&[("user", "hi")]), &answer)
            .await?;
        let log = run.wait("turn.rhai", 1).await?;
        proxy.stop().await?;
        assert_eq!(logged(&log), ["completed true"], "{log}");
        Ok(())
    })
    .await
}

/// Checks that every expected text is part of a line, in this order.
fn assert_lines(log: &str, expected: &[&str]) {
    let mut lines = log.lines();
    for text in expected {
        assert!(lines.any(|line| line.contains(text)), "{text} in {log}");
    }
}

#[tokio::test]
async fn the_diagnostics_script_shows_an_exchange_and_each_tool_result_once() -> Result<()> {
    within(async {
        let run = Run::new(&[("diagnostics.rhai", DIAGNOSTICS)]).await?;
        let proxy = run.launch().await?;
        let request = json!({"messages": [
            {"role": "user", "content": "list"},
            {"role": "assistant", "tool_calls": [{
                "id": "call_1", "type": "function",
                "function": {"name": "bash", "arguments": "{}"}
            }]},
            {"role": "tool", "content": "total 12\nexample\n", "tool_call_id": "call_1"},
            {"role": "tool", "content": "some output", "tool_call_id": "call_unknown"}
        ]});
        let answer = json!({
            "id": "answer-1",
            "choices": [{"finish_reason": "tool_calls", "message": {
                "content": "final answer", "reasoning_content": "deep thought",
                "tool_calls": [{"id": "call_2", "function": {"name": "read", "arguments": "{\"a\": 1}"}}]
            }}],
            "usage": {
                "prompt_tokens": 10, "completion_tokens": 4, "total_tokens": 14,
                "completion_tokens_details": {"reasoning_tokens": 2},
                "prompt_tokens_details": {"cached_tokens": 6}
            }
        });
        for _ in 0..2 {
            run.send(&proxy, CHAT, &request, &answer).await?;
        }
        let log = run.wait("exchange finished", 2).await?;
        proxy.stop().await?;
        let size = format!("request POST {CHAT}: {} bytes, complete=true, ", request.to_string().len());
        assert_lines(&log, &[
            &size,
            "tool result bash (call_1): 17 chars: total 12\\nexample\\n",
            "tool result ? (call_unknown): 11 chars: some output",
            "upstream response POST /v1/chat/completions status=200 streaming=false latency=",
            "tool call read({\"a\": 1})",
            "Raw: ",
            "response complete POST /v1/chat/completions: content=12 chars, thinking=12 chars",
            "usage: prompt=10 completion=4 reasoning=2 cached=6 total=14",
            "--- thinking ---\\ndeep thought",
            "--- content ---\\nfinal answer",
            "exchange finished POST /v1/chat/completions: ",
        ]);
        assert_lines(&log, &["finish_reason=tool_calls, response=answer-1, outcome=complete"]);
        assert_eq!(log.matches("tool result ").count(), 2, "{log}");
        assert!(!log.contains("WARN") && !log.contains("ERROR"), "{log}");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn the_diagnostics_script_shows_provider_tools_and_progress() -> Result<()> {
    within(async {
        let run = Run::new(&[("diagnostics.rhai", DIAGNOSTICS)]).await?;
        let proxy = run.launch().await?;
        let request = json!({"model": "m", "max_tokens": 9, "messages": roles(&[("user", "hi")])});
        let answer = json!({
            "type": "message", "role": "assistant", "stop_reason": "end_turn", "content": [
                {"type": "server_tool_use", "id": "s", "name": "web_search", "input": {"q": 1}},
                {"type": "web_search_tool_result", "tool_use_id": "s", "content": []},
                {"type": "redacted_thinking", "data": "opaque"},
                {"type": "text", "text": "found"}
            ]
        });
        run.send(&proxy, MESSAGES, &request, &answer).await?;
        let pieces: String = (0..25)
            .map(|_| {
                format!(
                    "data: {}\n\n",
                    json!({"choices": [{"delta": {"content": "é "}}]})
                )
            })
            .collect();
        let request = chat(&[("user", "hi")]).to_string();
        let wire = format!(
            "POST {CHAT} HTTP/1.1\r\nHost: local\r\nContent-Length: {}\r\n\r\n{request}",
            request.len()
        );
        let mut client = request_at(proxy.addresses[0], wire.as_bytes()).await?;
        let mut upstream = peer(&run.origin).await?;
        upstream.read_exact(&mut vec![0; request.len()]).await?;
        let reply = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n\
             {pieces}data: [DONE]\n\n"
        );
        upstream.write_all(reply.as_bytes()).await?;
        drop(upstream);
        headers(&mut client).await?;
        let log = run.wait("exchange finished", 2).await?;
        proxy.stop().await?;
        assert_lines(
            &log,
            &[
                "provider tool call web_search(",
                "provider tool result web_search_tool_result: ",
                "RedactedThinking redacted_thinking: ",
                "--- content ---\\nfound",
                "Prose: é ",
                "Prose: +3 bytes (75 total) é ",
            ],
        );
        assert!(!log.contains("WARN") && !log.contains("ERROR"), "{log}");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_failed_request_is_closed_and_its_credential_stays_hidden() -> Result<()> {
    within(async {
        let mut run = Run::new(&[
            ("diagnostics.rhai", DIAGNOSTICS),
            ("all.rhai", "fn on_event(e) { log(\"info\", `| ${e}`); }"),
        ])
        .await?;
        let proxy = run.launch().await?;
        let body = r#"{"mcp_servers":[{"authorization_token":"made-up-token"}],"messages":[{"#;
        let wire = format!(
            "POST {MESSAGES}?key=made-up-key HTTP/1.1\r\nHost: local\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        // The provider reads the request and closes without an answer.
        let mut client = request_at(proxy.addresses[0], wire.as_bytes()).await?;
        let mut upstream = peer(&run.origin).await?;
        upstream.read_exact(&mut vec![0; body.len()]).await?;
        drop(upstream);
        client.read_to_end(&mut Vec::new()).await?;
        run.wait("exchange finished", 1).await?;
        // Now nothing listens at the provider's address.
        run.origin = TcpListener::bind("127.0.0.1:0").await?;
        let mut client = request_at(proxy.addresses[0], wire.as_bytes()).await?;
        client.read_to_end(&mut Vec::new()).await?;
        run.wait("exchange finished", 2).await?;
        let log = run.wait("exchange_finished", 2).await?;
        proxy.stop().await?;
        let request = format!(
            "request POST {MESSAGES}: {} bytes, complete=true, body not shown: invalid JSON",
            body.len()
        );
        assert_lines(
            &log,
            &[
                &request,
                "upstream failed POST /v1/messages: upstream_headers_unavailable",
                "exchange finished POST /v1/messages: 0 bytes, total=",
            ],
        );
        assert_lines(
            &log,
            &[
                "complete=false, body not shown: incomplete upload",
                "upstream failed POST /v1/messages: upstream_connect",
                "exchange finished POST /v1/messages: 0 bytes, total=",
            ],
        );
        for unwanted in ["script error", "made-up-token", "made-up-key"] {
            assert!(!log.contains(unwanted), "{unwanted} in {log}");
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn both_event_families_have_their_own_state_and_callback_order() -> Result<()> {
    within(async {
        let script = r#"
fn on_exchange_started(e) { this.transport = 1; log("info", `| type ${this.keys()}`); }
fn on_exchange_finished(e) {
    log("info", `| finished ${this.keys()} ${e.emitted_at.contains("T")} ${type_of(e.emitted_at_ms)}`);
}
fn on_event(e) {
    if e.type == "exchange_started" { log("info", "| event exchange_started"); }
    if e.type == "response_frame" { log("info", `| raw ${type_of(e.raw)}`); }
}
fn on_step_completed(step) { this.model = 1; }
fn on_turn_completed(turn) { log("info", `| turn ${this.keys()}`); }
"#;
        let run = Run::new(&[("both.rhai", script)]).await?;
        let proxy = run.launch().await?;
        run.send(&proxy, CHAT, &chat(&[("user", "hi")]), &stop("answer"))
            .await?;
        run.wait("| turn", 1).await?;
        let log = run.wait("| finished", 1).await?;
        proxy.stop().await?;
        let plain = log.replace('"', "");
        let (turn, transport): (Vec<_>, Vec<_>) =
            logged(&plain).into_iter().partition(|line| line.starts_with("turn"));
        assert_eq!(turn, ["turn [model]"]);
        assert_eq!(
            transport,
            [
                "type [transport]",
                "event exchange_started",
                "raw blob",
                "finished [transport] true i64"
            ]
        );
        Ok(())
    })
    .await
}

#[tokio::test]
async fn slow_and_failing_transport_callbacks_delay_nothing() -> Result<()> {
    within(async {
        let run = Run::new(&[
            ("failing.rhai", "fn on_event(e) { throw \"boom\"; }"),
            ("slow.rhai", "fn on_event(e) { sleep(3600); }"),
            ("events.rhai", EVENTS),
        ])
        .await?;
        let proxy = run.launch().await?;
        for count in 1..=2 {
            run.send(&proxy, CHAT, &chat(&[("user", "hi")]), &stop("answer"))
                .await?;
            run.wait("| turn_completed", count).await?;
        }
        // Each of the eight events of an exchange fails on its own.
        let log = run.wait("script error", 16).await?;
        proxy.stop().await?;
        let error = log.lines().find(|line| line.contains("script error"));
        let error = error.context("no error")?;
        assert!(
            error.contains("failing.rhai") && error.contains("boom"),
            "{error}"
        );
        let verified = threadline_store::verify(run.dir.path().join("store"))?;
        assert!(verified.problems.is_empty());
        Ok(())
    })
    .await
}

#[tokio::test]
async fn different_tool_results_with_one_id_or_name_are_each_shown_once() -> Result<()> {
    within(async {
        let run = Run::new(&[("diagnostics.rhai", DIAGNOSTICS)]).await?;
        let proxy = run.launch().await?;
        let call = |name: &str, result: &str| {
            json!({"messages": [
                {"role": "user", "content": "go"},
                {"role": "assistant", "tool_calls": [{
                    "id": "call_1", "type": "function",
                    "function": {"name": name, "arguments": "{}"}
                }]},
                {"role": "tool", "content": result, "tool_call_id": "call_1"}
            ]})
        };
        let functions = json!({"messages": [
            {"role": "user", "content": "go"},
            {"role": "function", "name": "get", "content": "one"},
            {"role": "function", "name": "get", "content": "two"}
        ]});
        for _ in 0..2 {
            for request in [&functions, &call("read", "AAA"), &call("write", "BBB")] {
                run.send(&proxy, CHAT, request, &stop("ok")).await?;
            }
        }
        let log = run.wait("exchange finished", 6).await?;
        proxy.stop().await?;
        assert_lines(
            &log,
            &[
                "tool result get (): 3 chars: one",
                "tool result get (): 3 chars: two",
                "tool result read (call_1): 3 chars: AAA",
                "tool result write (call_1): 3 chars: BBB",
            ],
        );
        assert_eq!(log.matches("tool result ").count(), 4, "{log}");
        Ok(())
    })
    .await
}
