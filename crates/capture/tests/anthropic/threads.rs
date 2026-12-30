use super::*;
use std::time::Duration;
use threadline_store::conversation::{Call, Run};

/// One exchange of a conversation: the new messages and the reply.
struct Round {
    sent: Vec<Value>,
    reply: Value,
    reason: &'static str,
}

fn round(sent: Vec<Value>, reply: Value, reason: &'static str) -> Round {
    Round {
        sent,
        reply,
        reason,
    }
}

pub(super) fn assistant_text(text: &str) -> Value {
    json!([{"type":"text","text":text}])
}

pub(super) fn result(call: &str) -> Value {
    user(json!([{"type":"tool_result","tool_use_id":call,"content":"done"}]))
}

pub(super) fn opened(messages: Vec<Value>) -> Value {
    json!({"model":"m","max_tokens":8,"system":"be brief",
        "tools":[{"name":"read","input_schema":{}}],"messages":messages})
}

fn created(messages: Vec<Value>) -> Value {
    let mut body = opened(messages);
    body["thread"] = json!({"type":"create"});
    body
}

fn continued(previous: &str, messages: Vec<Value>) -> Value {
    json!({"model":"m","max_tokens":8,"messages":messages,
        "thread":{"type":"continue","previous_message_id":previous}})
}

pub(super) fn reply(id: &str, content: &Value, reason: &str) -> String {
    json!({"id":id,"type":"message","role":"assistant","model":"served","content":content,
        "stop_reason":reason,"usage":{"input_tokens":3,"output_tokens":2}})
    .to_string()
}

pub(super) struct Recorder {
    pub(super) dir: TempDir,
    pub(super) db: Connection,
    pub(super) writer: Option<ConversationStore>,
    exchanges: u128,
}

impl Recorder {
    pub(super) fn new() -> Result<Self> {
        let (dir, writer, db) = store()?;
        Ok(Self {
            dir,
            db,
            writer: Some(writer),
            exchanges: 0,
        })
    }

    pub(super) fn restart(&mut self) -> Result<()> {
        self.writer.take().unwrap().close()?;
        self.writer = Some(ConversationStore::open(self.dir.path())?);
        Ok(())
    }

    pub(super) fn events(&mut self, body: &Value, reply: Reply) -> Vec<TransportEvent> {
        let id = Uuid::from_u128(A.as_u128() + 16 + self.exchanges);
        self.exchanges += 1;
        let reply = Reply {
            protocol: Protocol::Anthropic,
            ..reply
        };
        let mut events = reply.events(id, body.to_string().as_bytes());
        for event in &mut events {
            event.observed_at += Duration::from_secs(self.exchanges as u64);
        }
        events
    }

    pub(super) fn write(&mut self, events: Vec<TransportEvent>) -> Result<()> {
        send(self.writer.as_mut().unwrap(), false, events)?;
        Ok(())
    }

    pub(super) fn send(
        &mut self,
        body: &Value,
        id: &str,
        content: &Value,
        reason: &str,
    ) -> Result<()> {
        let bytes = reply(id, content, reason);
        let events = self.events(body, Reply::json(bytes.as_bytes()));
        self.write(events)
    }

    /// Records a request whose client disconnects before the response ends.
    pub(super) fn disconnect(&mut self, body: &Value, id: &str) -> Result<()> {
        let start = json!({"type":"message_start","message":{"id":id,"type":"message",
            "role":"assistant","model":"served","content":[],"usage":{}}});
        let bytes = format!("event: message_start\ndata: {start}\n\n");
        let reply = Reply {
            failed: true,
            ..Reply::sse(bytes.as_bytes())
        };
        let events = self.events(body, reply);
        self.write(events)
    }

    pub(super) fn rows(&self, sql: &str) -> Vec<String> {
        text(&self.db, sql)
    }

    fn turns(&self) -> Vec<String> {
        self.rows("SELECT kind FROM turn ORDER BY rowid")
    }

    pub(super) fn issues(&self) -> Vec<String> {
        self.rows(
            "SELECT kind||'|'||stage||'|'||detail||'|'||COALESCE(candidates_json,'')
             FROM capture_issue ORDER BY rowid",
        )
    }

    pub(super) fn close(mut self) -> Result<Self> {
        self.writer.take().unwrap().close()?;
        assert!(verify(self.dir.path())?.problems.is_empty());
        Ok(self)
    }
}

type Message = (String, Option<String>, Vec<Run>, Vec<Call>);

fn parts(messages: Vec<RequestMessage>) -> Vec<Message> {
    messages
        .into_iter()
        .map(|m| (m.role, m.tool_call_id, m.runs, m.calls))
        .collect()
}

/// The conversation kept for a continuation of this response.
fn anchor(recorder: &Recorder, response: &str) -> Vec<Message> {
    let state: Vec<u8> = recorder
        .db
        .query_row("SELECT state FROM checkpoint", [], |row| row.get(0))
        .unwrap();
    let state: Value = serde_json::from_slice(&state).unwrap();
    let threads = state["tracker"]["threads"].as_object().unwrap();
    assert_eq!(threads.keys().collect::<Vec<_>>(), [response]);
    let request = threads[response][0]["request"].clone();
    parts(serde_json::from_value::<Request>(request).unwrap().messages)
}

fn parsed(messages: &[Value]) -> Result<Vec<Message>> {
    Ok(parts(
        Parsed::new(&opened(messages.to_vec()))?.request.messages,
    ))
}

const UNRESOLVED: &str = "unresolved|correlation|previous thread response not recorded|";

fn conversation() -> Vec<Round> {
    vec![
        round(
            vec![user(json!("read it"))],
            json!([
                {"type":"thinking","thinking":"plan","signature":"s1"},
                {"type":"text","text":"one <think>two</think> three"},
                {"type":"tool_use","id":"call_1","name":"read","input":{"p":"a"}},
                {"type":"tool_use","id":"call_2","name":"read","input":{"p":"a"}}
            ]),
            "tool_use",
        ),
        round(
            vec![result("call_1"), result("call_2")],
            json!([
                {"type":"server_tool_use","id":"srv_1","name":"web_search","input":{"q":"x"}},
                {"type":"web_search_tool_result","tool_use_id":"srv_1","content":[]}
            ]),
            "pause_turn",
        ),
        round(vec![], assistant_text("found"), "end_turn"),
        round(
            vec![user(json!("next"))],
            json!([
                {"type":"thinking","thinking":"","signature":"s2"},
                {"type":"thinking","thinking":"","signature":""},
                {"type":"text","text":" \n"},
                {"type":"text","text":"fine"}
            ]),
            "end_turn",
        ),
        round(vec![user(json!("last"))], assistant_text("bye"), "end_turn"),
    ]
}

#[test]
fn a_thread_and_the_same_conversation_in_full_are_stored_alike() -> Result<()> {
    let record = |threaded: bool, restart: bool| -> Result<Recorder> {
        let mut recorder = Recorder::new()?;
        let mut history = Vec::new();
        for (index, round) in conversation().into_iter().enumerate() {
            let body = if threaded && index > 0 {
                continued(&format!("msg_{index}"), round.sent.clone())
            } else {
                history.extend(round.sent.clone());
                if threaded {
                    created(history.clone())
                } else {
                    opened(history.clone())
                }
            };
            history.push(json!({"role":"assistant","content":round.reply}));
            let id = format!("msg_{}", index + 1);
            recorder.send(&body, &id, &round.reply, round.reason)?;
            if restart {
                recorder.restart()?;
            }
        }
        recorder.close()
    };
    let columns = |table: &str, excluded: &str| {
        format!(
            "SELECT group_concat(name) FROM pragma_table_info('{table}') WHERE name NOT IN ({excluded})"
        )
    };
    // Section IDs depend on the position, which the added section shifts.
    let stored = |recorder: &Recorder| -> Vec<Vec<String>> {
        ["session", "turn", "step", "context_entry", "section"]
            .into_iter()
            .map(|table| {
                let excluded = match table {
                    "section" => "'section_id','position'",
                    _ => "''",
                };
                let columns = &recorder.rows(&columns(table, excluded))[0];
                let filter = match table {
                    "section" => "WHERE kind!='ProviderContext'",
                    _ => "",
                };
                recorder.rows(&format!(
                    "SELECT json_array({columns}) FROM {table} {filter} ORDER BY rowid"
                ))
            })
            .collect()
    };
    let full = record(false, false)?;
    assert_eq!(count(&full.db, "session"), 1);
    assert_eq!(full.turns(), ["work", "work", "work"]);
    assert_eq!(
        full.rows("SELECT provider_id FROM step WHERE kind='ToolCall' ORDER BY rowid"),
        ["call_1", "call_2"]
    );
    let expected = stored(&full);
    let everything: Vec<Value> = conversation()
        .into_iter()
        .flat_map(|round| {
            let reply = json!({"role":"assistant","content":round.reply});
            round.sent.into_iter().chain([reply])
        })
        .collect();
    for restart in [false, true] {
        let thread = record(true, restart)?;
        assert_eq!(count(&thread.db, "section WHERE kind='ProviderContext'"), 3);
        assert_eq!(stored(&thread), expected, "restart {restart}");
        assert_eq!(anchor(&thread, "msg_5"), parsed(&everything)?);
        assert_eq!(count(&thread.db, "capture_issue"), 0);
    }
    Ok(())
}

#[test]
fn a_response_that_cannot_be_continued_leaves_the_next_request_unresolved() -> Result<()> {
    let mut recorder = Recorder::new()?;
    let hello = vec![user(json!("hello"))];
    recorder.send(
        &created(hello.clone()),
        "msg_1",
        &assistant_text("no"),
        "refusal",
    )?;
    recorder.send(
        &continued("msg_1", vec![user(json!("again"))]),
        "msg_2",
        &assistant_text("yes"),
        "end_turn",
    )?;
    assert_eq!(recorder.issues(), [UNRESOLVED]);
    assert_eq!(count(&recorder.db, "session"), 2);
    // The unresolved request is itself an anchor, so one gap leaves one issue.
    recorder.send(
        &continued("msg_2", vec![user(json!("more"))]),
        "msg_3",
        &assistant_text("ok"),
        "end_turn",
    )?;
    let recorder = recorder.close()?;
    assert_eq!(recorder.issues(), [UNRESOLVED]);
    assert_eq!(count(&recorder.db, "session"), 2);
    Ok(())
}

#[test]
fn a_disconnected_continuation_can_be_retried() -> Result<()> {
    for restart in [false, true] {
        let mut recorder = Recorder::new()?;
        recorder.send(
            &created(vec![user(json!("hello"))]),
            "msg_1",
            &assistant_text("hi"),
            "end_turn",
        )?;
        let next = continued("msg_1", vec![user(json!("next"))]);
        recorder.disconnect(&next, "msg_lost")?;
        if restart {
            recorder.restart()?;
        }
        recorder.send(&next, "msg_2", &assistant_text("ok"), "end_turn")?;
        // The first response has now been continued and is no longer kept.
        recorder.send(&next, "msg_3", &assistant_text("ok"), "end_turn")?;
        let recorder = recorder.close()?;
        assert_eq!(recorder.issues(), [UNRESOLVED]);
        let turns = "SELECT count(*)||'' FROM turn GROUP BY session_id ORDER BY 1";
        assert_eq!(recorder.rows(turns), ["1", "2"], "restart {restart}");
    }
    Ok(())
}

#[test]
fn a_session_header_takes_precedence_over_the_continued_session() -> Result<()> {
    let mut recorder = Recorder::new()?;
    let first = created(vec![user(json!("hello"))]);
    recorder.send(&first, "msg_1", &assistant_text("hi"), "end_turn")?;
    for (previous, id) in [("msg_1", "msg_2"), ("msg_missing", "msg_3")] {
        let bytes = reply(id, &assistant_text("ok"), "end_turn");
        let body = continued(previous, vec![user(json!(id))]);
        let mut events = recorder.events(&body, Reply::json(bytes.as_bytes()));
        let EventKind::RequestStarted { headers, .. } = &mut events[0].kind else {
            unreachable!()
        };
        headers.session_headers = vec![("session_id", "stated".into())];
        recorder.write(events)?;
    }
    let recorder = recorder.close()?;
    assert_eq!(recorder.issues(), [UNRESOLVED]);
    assert_eq!(
        recorder.rows(
            "SELECT COALESCE(harness_id,'')||'|'||
                (SELECT count(*) FROM turn WHERE turn.session_id=session.session_id AND kind='work')
             FROM session ORDER BY started_ts_us"
        ),
        ["|1", "stated|2"]
    );
    Ok(())
}

#[test]
fn a_response_recorded_more_than_once_is_not_guessed() -> Result<()> {
    let mut recorder = Recorder::new()?;
    for text in ["left", "right"] {
        recorder.send(
            &created(vec![user(json!(text))]),
            "msg_1",
            &assistant_text(text),
            "end_turn",
        )?;
    }
    recorder.send(
        &continued("msg_1", vec![user(json!("next"))]),
        "msg_2",
        &assistant_text("ok"),
        "end_turn",
    )?;
    let recorder = recorder.close()?;
    let mut sessions = recorder.rows("SELECT session_id FROM session ORDER BY rowid LIMIT 2");
    sessions.sort();
    assert_eq!(count(&recorder.db, "session"), 3);
    assert_eq!(
        recorder.issues(),
        [format!(
            "ambiguous|correlation|previous thread response recorded more than once|{}",
            serde_json::to_string(&sessions)?
        )]
    );
    Ok(())
}

#[test]
fn an_unknown_response_keeps_what_the_request_shows() -> Result<()> {
    let call = json!([{"type":"tool_use","id":"call_1","name":"read","input":{}}]);
    let context = "SELECT count(*)||'' FROM context_entry WHERE step_id IN
        (SELECT step_id FROM step WHERE turn_id=(SELECT turn_id FROM turn ORDER BY rowid DESC LIMIT 1))";
    for (name, sent, sessions, kind, recalled) in [
        ("message", vec![user(json!("next"))], 2, "work", "0"),
        ("nothing", vec![], 2, "history", "0"),
        ("unknown call", vec![result("call_9")], 2, "history", "0"),
        ("known call", vec![result("call_1")], 1, "history", "2"),
    ] {
        let mut recorder = Recorder::new()?;
        let first = opened(vec![user(json!("hello"))]);
        recorder.send(&first, "msg_1", &call, "tool_use")?;
        let mut events = {
            let bytes = reply("msg_3", &assistant_text("ok"), "end_turn");
            recorder.events(
                &continued("msg_missing", sent),
                Reply::json(bytes.as_bytes()),
            )
        };
        // A reused connection alone does not identify the session.
        if let EventKind::RequestStarted { connection_id, .. } = &mut events[0].kind {
            *connection_id = Uuid::from_u128(A.as_u128() + 16 + 100);
        }
        recorder.write(events)?;
        let recorder = recorder.close()?;
        assert_eq!(recorder.issues(), [UNRESOLVED], "{name}");
        assert_eq!(count(&recorder.db, "session"), sessions, "{name}");
        assert_eq!(recorder.turns(), ["work", kind], "{name}");
        assert_eq!(
            count(&recorder.db, "section WHERE kind='ProviderContext'"),
            1
        );
        assert_eq!(recorder.rows(context), [recalled], "{name}");
        let linked = "step AS r JOIN step AS c ON r.parent_id=c.step_id
            WHERE r.kind='ToolResult' AND c.kind='ToolCall'";
        assert_eq!(
            count(&recorder.db, linked),
            i64::from(name == "known call"),
            "{name}"
        );
    }
    Ok(())
}

#[test]
fn a_resumed_or_retried_response_stays_on_the_newest_turn() -> Result<()> {
    let call = json!([{"type":"tool_use","id":"call_1","name":"read","input":{}}]);
    let rounds = [
        (user(json!("one")), call, "tool_use"),
        (result("call_1"), assistant_text("answer"), "end_turn"),
        (user(json!("two")), assistant_text("part"), "pause_turn"),
    ];
    for case in 0..8 {
        let (threaded, restart, retry) = (case & 1 > 0, case & 2 > 0, case & 4 > 0);
        let name = format!("threaded {threaded}, restart {restart}, retry {retry}");
        let mut recorder = Recorder::new()?;
        let mut history = Vec::new();
        for (index, (sent, content, reason)) in rounds.iter().enumerate() {
            history.push(sent.clone());
            let body = match index {
                _ if !threaded => opened(history.clone()),
                0 => created(history.clone()),
                _ => continued(&format!("msg_{index}"), vec![sent.clone()]),
            };
            if index == 2 && retry {
                recorder.disconnect(&body, "msg_lost")?;
                if restart {
                    recorder.restart()?;
                }
                recorder.send(&body, "msg_last", &assistant_text("end"), "end_turn")?;
            } else {
                recorder.send(&body, &format!("msg_{}", index + 1), content, reason)?;
            }
            history.push(json!({"role":"assistant","content":content}));
        }
        if !retry {
            if restart {
                recorder.restart()?;
            }
            let body = if threaded {
                continued("msg_3", vec![])
            } else {
                opened(history)
            };
            recorder.send(&body, "msg_last", &assistant_text("end"), "end_turn")?;
        }
        let recorder = recorder.close()?;
        let expected = if retry {
            ["0|completed|msg_2", "1|completed|msg_last"]
        } else {
            ["0|completed|msg_2", "1|completed|msg_3,msg_last"]
        };
        let turns = "SELECT seq||'|'||status||'|'||
            (SELECT group_concat(response_id) FROM
                (SELECT response_id FROM step
                 WHERE step.turn_id=turn.turn_id AND kind='Prose' ORDER BY seq))
            FROM turn ORDER BY seq";
        assert_eq!(recorder.rows(turns), expected, "{name}");
    }
    Ok(())
}

#[test]
fn a_repeated_prompt_after_an_unknown_response_is_kept() -> Result<()> {
    for (prompt, connection) in [
        ("continue", "stated"),
        ("continue", "reused"),
        ("continue", "fresh"),
        ("other", "stated"),
        ("other", "reused"),
    ] {
        for retry in [false, true] {
            let name = format!("{prompt}, {connection}, retry {retry}");
            let mut recorder = Recorder::new()?;
            let write = |recorder: &mut Recorder, body: &Value, reply: Reply| {
                let mut events = recorder.events(body, reply);
                let EventKind::RequestStarted {
                    headers,
                    connection_id,
                    ..
                } = &mut events[0].kind
                else {
                    unreachable!()
                };
                match connection {
                    "stated" => headers.session_headers = vec![("session_id", "s".into())],
                    "reused" => *connection_id = CONNECTION,
                    _ => {}
                }
                recorder.write(events)
            };
            let first = reply("msg_1", &assistant_text("ok"), "end_turn");
            let body = opened(vec![user(json!("continue"))]);
            write(&mut recorder, &body, Reply::json(first.as_bytes()))?;
            let next = continued("msg_missing", vec![user(json!(prompt))]);
            if retry && connection != "fresh" {
                let cut = Reply {
                    failed: true,
                    ..Reply::sse(b"")
                };
                write(&mut recorder, &next, cut)?;
            }
            let last = reply("msg_3", &assistant_text("done"), "end_turn");
            write(&mut recorder, &next, Reply::json(last.as_bytes()))?;
            let recorder = recorder.close()?;
            let kinds = "SELECT group_concat(kind) FROM
                (SELECT turn_id, kind FROM step ORDER BY rowid) GROUP BY turn_id";
            assert_eq!(
                recorder.rows(kinds),
                [
                    "UserContext,UserMessage,Prose",
                    "UserContext,UserMessage,Prose"
                ],
                "{name}"
            );
            assert_eq!(recorder.turns(), ["work", "work"], "{name}");
            assert_eq!(
                count(&recorder.db, "section WHERE kind='ProviderContext'"),
                1,
                "{name}"
            );
            let requests = 1 + usize::from(retry && connection != "fresh");
            assert_eq!(recorder.issues(), vec![UNRESOLVED; requests], "{name}");
        }
    }
    Ok(())
}
