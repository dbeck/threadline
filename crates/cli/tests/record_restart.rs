#![cfg(unix)]

use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OptionalExtension};
use serde_json::{Value, json};
use tempfile::{TempDir, tempdir};
use tokio::net::TcpListener;
use tokio::time::{sleep, timeout};

#[path = "record_restart/anthropic.rs"]
mod anthropic;
#[allow(dead_code)]
mod common;
#[path = "../../../tests/conversation.rs"]
mod conversation;
#[path = "../../../tests/encoding.rs"]
mod encoding;
#[path = "record_restart/interruption.rs"]
mod interruption;
#[allow(dead_code)]
#[path = "common/proxy.rs"]
mod proxy;
#[allow(dead_code)]
#[path = "common/record.rs"]
mod recorder;
#[path = "record_restart/routes.rs"]
mod routes;
#[path = "record_restart/stream.rs"]
mod stream;
#[path = "record_restart/usage.rs"]
mod usage;

use common::{cli, stdout};
use conversation::{normalized, parsed_hashes, snapshot, stripped_copy};
use proxy::{Proxy, db, headers, read_chunk, request_at};
use recorder::count;
use stream::*;

struct Origin {
    protocol: &'static str,
    listener: TcpListener,
}

impl Origin {
    async fn bind(protocol: &'static str) -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        Ok(Self { protocol, listener })
    }
}

struct Run {
    dir: TempDir,
    db: Connection,
    origins: Vec<Origin>,
    inline_thinking: Option<&'static str>,
}

async fn launch(
    root: &Path,
    origins: &[Origin],
    raw: bool,
    inline_thinking: Option<&str>,
) -> Result<Proxy> {
    let mut routes = Vec::with_capacity(origins.len());
    for origin in origins {
        let url = format!("http://{}", origin.listener.local_addr()?);
        routes.push((origin.protocol, url));
    }
    Proxy::record_protocols(root, &routes, raw, inline_thinking).await
}

impl Run {
    async fn start(dir: TempDir, raw: bool) -> Result<(Self, Proxy)> {
        Self::start_routes(dir, raw, 1).await
    }

    async fn start_routes(dir: TempDir, raw: bool, routes: usize) -> Result<(Self, Proxy)> {
        Self::start_protocols(dir, raw, &vec!["openai"; routes]).await
    }

    async fn start_protocols(
        dir: TempDir,
        raw: bool,
        protocols: &[&'static str],
    ) -> Result<(Self, Proxy)> {
        Self::start_mode(dir, raw, protocols, None).await
    }

    async fn start_mode(
        dir: TempDir,
        raw: bool,
        protocols: &[&'static str],
        inline_thinking: Option<&'static str>,
    ) -> Result<(Self, Proxy)> {
        let mut origins = Vec::with_capacity(protocols.len());
        for protocol in protocols {
            origins.push(Origin::bind(protocol).await?);
        }
        let proxy = launch(dir.path(), &origins, raw, inline_thinking).await?;
        let db = db(dir.path())?;
        Ok((
            Self {
                dir,
                db,
                origins,
                inline_thinking,
            },
            proxy,
        ))
    }

    async fn launch(&self, raw: bool) -> Result<Proxy> {
        launch(self.root(), &self.origins, raw, self.inline_thinking).await
    }

    fn root(&self) -> &Path {
        self.dir.path()
    }

    fn head(&self) -> Result<i64> {
        Ok(self.db.query_row(
            "SELECT CAST(value AS INTEGER) FROM meta WHERE key='parsed_change_head'",
            [],
            |r| r.get(0),
        )?)
    }

    fn checkpoint(&self) -> Result<i64> {
        Ok(self
            .db
            .query_row("SELECT last_change_seq FROM checkpoint", [], |r| r.get(0))?)
    }

    fn inputs(&self, id: &str) -> Result<Vec<String>> {
        let mut stmt = self.db.prepare(
            "SELECT input.value ->> 'kind' FROM parsed_change, json_each(inputs_json) input
            WHERE exchange_id=?1 ORDER BY change_seq,input.key",
        )?;
        Ok(stmt
            .query_map([id], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?)
    }

    async fn wait(&self, id: &str, kind: &str) -> Result<()> {
        let mut observed = Vec::new();
        timeout(Duration::from_secs(5), async {
            loop {
                observed = self.inputs(id)?;
                if observed.iter().any(|k| k == kind) {
                    return anyhow::Ok(());
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .with_context(|| format!("waiting for {kind} in {id}, found {observed:?}"))?
    }

    fn check_outcome(&self, id: &str) -> Result<()> {
        let mut stmt = self.db.prepare(
            "SELECT input.value ->> 'outcome' FROM parsed_change, json_each(inputs_json) input
             WHERE exchange_id=?1 AND input.value ->> 'kind'='response_complete'",
        )?;
        let outcomes = stmt
            .query_map([id], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert_eq!(outcomes, ["complete"], "exchange {id}");
        Ok(())
    }

    async fn restart(&self, mut proxy: Proxy, fresh: bool, raw: bool) -> Result<Proxy> {
        let before = snapshot(&self.db)?;
        let head = self.head()?;
        proxy.child.kill().await?;
        assert!(self.checkpoint()? < head);
        if fresh {
            self.launch(false).await?.stop().await?;
        }
        let next = self.launch(raw).await?;
        assert_eq!(self.head()?, head);
        if fresh {
            assert_eq!(self.checkpoint()?, head);
        } else {
            assert!(self.checkpoint()? < head);
        }
        assert_eq!(snapshot(&self.db)?, before);
        Ok(next)
    }

    async fn chat(&self, proxy: &Proxy, messages: &[Value], header: bool) -> Result<Stream> {
        let header = header.then_some(CLIENT);
        self.chat_at(proxy, 0, messages, header).await
    }

    async fn chat_at(
        &self,
        proxy: &Proxy,
        route: usize,
        messages: &[Value],
        header: Option<&str>,
    ) -> Result<Stream> {
        let body = json!({"model":"test","stream":true,"messages":messages});
        Stream::open_at(self, proxy, route, CHAT, &body.to_string(), header).await
    }

    fn check_raw(&self, expected: &[String]) -> Result<()> {
        let list = String::from_utf8(stdout(cli(self.root(), &["exchange", "list"])))?;
        let mut actual: Vec<_> = list
            .lines()
            .map(|l| l.split('\t').next().unwrap())
            .collect();
        actual.reverse();
        assert_eq!(actual, expected);
        Ok(())
    }
}

fn history(prompt: &str) -> Vec<Value> {
    vec![
        json!({"role":"system","content":"guide"}),
        json!({"role":"user","content":prompt}),
        json!({"role":"assistant","content":"checking","tool_calls":[call(prompt)]}),
        json!({"role":"tool","tool_call_id":"call_1","content":format!("result {prompt}")}),
        json!({"role":"assistant","content":"done"}),
        json!({"role":"user","content":"again"}),
    ]
}

fn compare(control: &Run, run: &Run) -> Result<()> {
    compare_with_issues(control, run, 0)
}

fn compare_with_issues(control: &Run, run: &Run, issues: i64) -> Result<()> {
    assert_eq!(normalized(&control.db)?, normalized(&run.db)?);
    assert_eq!(parsed_hashes(&control.db)?, parsed_hashes(&run.db)?);
    for capture in [control, run] {
        assert_eq!(count(&capture.db, "capture_issue")?, issues);
        assert!(
            threadline_store::verify(capture.root())?
                .problems
                .is_empty()
        );
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq)]
enum Recording {
    Continuous,
    Raw,
    Restart,
    SwitchRaw,
}

async fn conversation(mode: Recording, header: bool) -> Result<Run> {
    use Recording::*;
    let (run, mut proxy) = Run::start(tempdir()?, mode == Raw).await?;
    let messages = history("first");
    let mut retained = Vec::new();
    let mut earlier = Vec::new();
    for phase in 0..3 {
        let stream = run.chat(&proxy, &messages[..2 * phase + 2], header).await?;
        let coding = if mode == Continuous {
            "gzip"
        } else {
            "identity"
        };
        let id = match phase {
            0 => stream.tool(&run, "first").await?,
            1 => stream.reply(&run, "done", coding).await?,
            _ => stream.reply(&run, "next", "identity").await?,
        };
        let steps = snapshot(&run.db)?.remove("step").unwrap();
        assert!(steps.starts_with(&earlier));
        earlier = steps;
        if mode == Raw || (mode == SwitchRaw && phase == 1) {
            retained.push(id);
        }
        run.check_raw(&retained)?;
        if matches!(mode, Restart | SwitchRaw) {
            proxy = run
                .restart(proxy, phase % 2 == 1, mode == SwitchRaw && phase == 0)
                .await?;
        }
    }
    proxy.stop().await?;
    assert_eq!(count(&run.db, "session")?, 1);
    assert_eq!(count(&run.db, "turn WHERE status='completed'")?, 2);
    assert_eq!(count(&run.db, "step WHERE kind='UserMessage'")?, 2);
    run.check_raw(&retained)?;
    check_result(&run, "first")?;
    Ok(run)
}

#[tokio::test]
async fn completed_exchanges_survive_checkpoint_and_tail_replay() -> Result<()> {
    timeout(Duration::from_secs(30), async {
        for header in [false, true] {
            let control = conversation(Recording::Continuous, header).await?;
            let run = conversation(Recording::Restart, header).await?;
            compare(&control, &run)?;
        }
        Ok(())
    })
    .await?
}

fn check_result(run: &Run, prompt: &str) -> Result<()> {
    let mut stmt = run.db.prepare(
        "SELECT user_blob.path, call_blob.path, result_blob.path FROM step result
         JOIN step call ON result.parent_id=call.step_id AND result.turn_id=call.turn_id
              AND result.session_id=call.session_id
         JOIN step opening ON opening.turn_id=call.turn_id AND opening.kind='UserMessage'
         JOIN blob user_blob ON user_blob.hash=opening.content_hash
         JOIN blob call_blob ON call_blob.hash=call.content_hash
         JOIN blob result_blob ON result_blob.hash=result.content_hash
         WHERE result.kind='ToolResult' AND call.kind='ToolCall' AND call.direction='response'
           AND call.provider_id='call_1' AND call.provider_index=0",
    )?;
    let mut rows = stmt.query([])?;
    let mut found = 0;
    while let Some(row) = rows.next()? {
        let read = |index: usize| -> Result<String> {
            Ok(std::fs::read_to_string(
                run.root().join("blobs").join(row.get::<_, String>(index)?),
            )?)
        };
        if read(0)? == prompt {
            found += 1;
            assert_eq!(read(1)?, format!("read\n{{\"path\":\"{prompt}\"}}"));
            assert_eq!(read(2)?, format!("result {prompt}"));
        }
    }
    assert_eq!(found, 1, "result for {prompt}");
    Ok(())
}

fn check_reads(run: &Run) -> Result<()> {
    let read = |args: &[&str]| String::from_utf8(stdout(cli(run.root(), args)));
    read(&["store", "verify"])?;
    let turns = read(&["turn", "list", "--kind", "work"])?;
    let latest = turns.lines().next().unwrap().split('\t').next().unwrap();
    let steps = read(&["turn", "steps", "--turn-id", latest])?;
    let reference = steps
        .lines()
        .find(|line| line.contains("\tUserMessage\t"))
        .unwrap()
        .split('\t')
        .nth(2)
        .unwrap();
    assert_eq!(read(&["turn", "steps", "--from-step", reference])?, steps);
    assert_eq!(read(&["step", "content", reference])?, "more");
    let context = read(&["turn", "context", "--turn-id", latest])?;
    assert!(!context.is_empty());
    let sections = read(&["turn", "sections", "--turn-id", latest])?;
    let system = sections
        .lines()
        .find(|line| line.contains("\tSystemPrompt\t"))
        .unwrap()
        .split('\t')
        .nth(2)
        .unwrap();
    assert_eq!(read(&["section", "content", system])?, "guide");
    Ok(())
}

#[tokio::test]
async fn switching_retention_and_removing_raw_evidence_leave_the_same_conversation() -> Result<()> {
    timeout(Duration::from_secs(30), async {
        let control = conversation(Recording::Continuous, false).await?;
        let raw = conversation(Recording::Raw, false).await?;
        let switched = conversation(Recording::SwitchRaw, false).await?;
        compare(&control, &raw)?;
        compare(&control, &switched)?;

        let copy = stripped_copy(&switched.dir, &switched.db)?;
        let mut messages = history("first");
        messages.push(json!({"role":"assistant","content":"next"}));
        messages.push(json!({"role":"user","content":"more"}));
        let mut appended = Vec::new();
        for dir in [control.dir, copy] {
            let (run, proxy) = Run::start(dir, false).await?;
            run.chat(&proxy, &messages, false)
                .await?
                .reply(&run, "last", "identity")
                .await?;
            proxy.stop().await?;
            assert_eq!(count(&run.db, "event")?, 0);
            assert_eq!(count(&run.db, "session")?, 1);
            check_reads(&run)?;
            appended.push(run);
        }
        compare(&appended[0], &appended[1])
    })
    .await?
}

// With two listeners each client uses its own.
async fn parallel(restart: bool, routes: usize) -> Result<Run> {
    let (run, mut proxy) = Run::start_routes(tempdir()?, false, routes).await?;
    let last = routes - 1;
    let a = history("A");
    let b = history("B");
    let left = run.chat(&proxy, &a[..2], false).await?;
    let right = run.chat_at(&proxy, last, &b[..2], None).await?;
    tokio::try_join!(left.tool(&run, "A"), right.tool(&run, "B"))?;
    let original = snapshot(&run.db)?;
    if restart {
        proxy = run.restart(proxy, false, false).await?;
    }
    let right = run.chat_at(&proxy, last, &b[..4], None).await?;
    let left = run.chat(&proxy, &a[..4], false).await?;
    tokio::try_join!(
        right.reply(&run, "B done", "identity"),
        left.reply(&run, "A done", "identity")
    )?;
    let answered = snapshot(&run.db)?;
    assert!(answered["step"].starts_with(&original["step"]));
    if restart {
        proxy = run.restart(proxy, true, false).await?;
    }
    run.chat(&proxy, &a[..2], false)
        .await?
        .reply(&run, "new", "identity")
        .await?;
    proxy.stop().await?;
    assert!(snapshot(&run.db)?["step"].starts_with(&answered["step"]));
    assert_eq!(count(&run.db, "session")?, 3);
    assert_eq!(count(&run.db, "turn WHERE status='completed'")?, 3);
    check_result(&run, "A")?;
    check_result(&run, "B")?;
    Ok(run)
}

#[tokio::test]
async fn parallel_results_find_their_own_call_and_a_repeat_opens_a_new_session() -> Result<()> {
    timeout(Duration::from_secs(30), async {
        let control = parallel(false, 1).await?;
        for (restart, routes) in [(true, 1), (false, 2), (true, 2)] {
            compare(&control, &parallel(restart, routes).await?)?;
        }
        Ok(())
    })
    .await?
}
