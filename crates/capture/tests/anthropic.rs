mod common;

use anyhow::Result;
use common::*;
use rusqlite::Connection;
use serde_json::{Value, json};
use tempfile::TempDir;
use threadline_capture::ExchangeCapture;
use threadline_store::conversation::{ParsedEvent, Request, RequestMessage};
use threadline_store::{ConversationStore, verify};
use threadline_transport::events::{
    BodySummary, ContentHeaders, EventKind, Protocol, ResponseHeaders, TransportEvent,
};
use uuid::Uuid;

const MESSAGES: &str = "/v1/messages";

fn begin(id: Uuid, path: &str) -> TransportEvent {
    let mut first = start(id, path, "identity");
    if let EventKind::RequestStarted { protocol, .. } = &mut first.kind {
        *protocol = Protocol::Anthropic;
    }
    first
}

fn upload(writer: &mut ConversationStore, id: Uuid, path: &str, body: &[u8]) -> Result<()> {
    let mut capture = ExchangeCapture::new(writer);
    capture.apply(&begin(id, path))?;
    capture.apply(&chunk(id, 1, 0, body))?;
    capture.apply(&complete(id, 2, body.len()))?;
    let summary = BodySummary {
        request_bytes: body.len() as u64,
        request_complete: true,
        response_bytes: 0,
    };
    let head = EventKind::ResponseStarted {
        status: "200".parse()?,
        headers: ResponseHeaders {
            provider_request_id: None,
            lb_request_id: None,
            provider_receive_time: None,
        },
        content_headers: ContentHeaders {
            content_type: Some("application/json".parse()?),
            content_encoding: vec![],
            content_length: None,
        },
    };
    capture.apply(&event(id, 3, head))?;
    let finished = EventKind::Completed {
        status: "200".parse()?,
        body: summary,
    };
    capture.apply(&event(id, 4, finished))?;
    Ok(())
}

struct Parsed {
    dir: TempDir,
    db: Connection,
    request: Box<Request>,
}

impl Parsed {
    fn new(body: &Value) -> Result<Self> {
        let (dir, mut writer, db) = store()?;
        upload(&mut writer, A, MESSAGES, body.to_string().as_bytes())?;
        writer.close()?;
        assert_eq!(count(&db, "capture_issue"), 0);
        assert!(verify(dir.path())?.problems.is_empty());
        let request = request(&db, 2);
        Ok(Self { dir, db, request })
    }

    fn read(&self, hash: &str) -> String {
        blob(&self.dir, &self.db, hash)
    }

    fn json(&self, hash: &Option<String>) -> Value {
        serde_json::from_str(&self.read(hash.as_ref().unwrap())).unwrap()
    }

    fn runs(&self, message: &RequestMessage) -> Vec<(Option<String>, String)> {
        message
            .runs
            .iter()
            .map(|run| (run.kind.clone(), self.read(&run.content_hash)))
            .collect()
    }
}

fn user(content: Value) -> Value {
    json!({"role": "user", "content": content})
}

fn assistant(content: Value) -> Value {
    json!({"role": "assistant", "content": content})
}

fn image() -> Value {
    json!({"type":"image","source":{"type":"base64","media_type":"image/png","data":"aWNvbg=="}})
}

fn text(db: &Connection, sql: &str) -> Vec<String> {
    db.prepare(sql)
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

#[test]
fn tool_results_and_system_messages_stay_separate_and_verbatim() -> Result<()> {
    let addition = json!({"type":"tool_addition","tools":[{"name":"grep"}]});
    let parsed = Parsed::new(&json!({
        "model":"m",
        "system":[{"type":"text","text":"one"},{"type":"text","text":"two"}],
        "messages":[
            user(json!([
                {"type":"tool_result","tool_use_id":"a","content":" A\n","is_error":true},
                {"type":"tool_result","tool_use_id":"b","content":[
                    {"type":"text","text":"x "},{"type":"text","text":"<think>y</think>\n"}
                ]},
                {"type":"tool_result","tool_use_id":"c"},
                {"type":"tool_result","tool_use_id":"d","content":[image()]},
                {"type":"text","text":"caption"}
            ])),
            {"role":"system","content":"Use new tools"},
            {"role":"system","content":[{"type":"text","text":"block form"},{"type":"text","text":"\n"}]},
            {"role":"system","content":[addition]},
        ]
    }))?;
    let messages = &parsed.request.messages;
    let roles: Vec<_> = messages.iter().map(|m| m.role.as_str()).collect();
    assert_eq!(
        roles,
        [
            "system",
            "system",
            "tool",
            "tool",
            "tool",
            "tool",
            "user",
            "system_message",
            "system_message",
            "system_message"
        ]
    );
    let contents: Vec<_> = messages
        .iter()
        .map(|m| parsed.read(&m.content_hash))
        .collect();
    assert_eq!(contents[2], " A\n");
    assert_eq!(contents[3], "x \n<think>y</think>\n");
    assert_eq!(contents[4], "");
    assert_eq!(contents[5], json!([image()]).to_string());
    assert_eq!(contents[6..9], ["caption", "Use new tools", "block form"]);
    let ids: Vec<_> = messages[2..6]
        .iter()
        .map(|m| m.tool_call_id.as_deref())
        .collect();
    assert_eq!(ids, [Some("a"), Some("b"), Some("c"), Some("d")]);
    assert_eq!(
        parsed.json(&messages[2].extra_hash),
        json!({"is_error":true})
    );
    assert_eq!(messages[6].opens_turn, Some(false));
    assert_eq!(messages[9].blocks[0].kind, "ToolDefinitions");
    assert_eq!(contents[9], addition.to_string());
    let sections = "SELECT kind FROM section ORDER BY kind";
    assert_eq!(
        text(&parsed.db, sections),
        ["SystemPrompt", "SystemPrompt", "ToolDefinitions"]
    );
    assert_eq!(count(&parsed.db, "step WHERE kind='SystemMessage'"), 3);
    assert_eq!(count(&parsed.db, "turn"), 1);
    Ok(())
}

#[test]
fn assistant_blocks_keep_their_kind_index_and_leftover_fields() -> Result<()> {
    let search = json!({"type":"server_tool_use","id":"srv","name":"web_search","input":{"q":"x"}});
    let found = json!({"type":"web_search_tool_result","tool_use_id":"srv","content":[]});
    let custom = json!({"type":"new_block","value":1});
    let parsed = Parsed::new(&json!({
        "messages":[user(json!("go")), assistant(json!([
            {"type":"thinking","thinking":"plan ","signature":"sig"},
            {"type":"thinking","thinking":"","signature":"opaque"},
            {"type":"thinking","thinking":""},
            {"type":"text","text":"\n\n"},
            {"type":"text","text":"a<think>b</think>c","citations":[{"url":"u"}]},
            {"type":"tool_use","id":"call","name":"read","input":{"z":1,"a":2},"caller":"direct"},
            {"type":"tool_use","id":"empty","name":"list"},
            search, found, {"type":"redacted_thinking","data":"d"}, custom
        ])), assistant(json!("<think>d</think>e"))]
    }))?;
    let messages = &parsed.request.messages;
    let blocks: Vec<_> = messages[1..].iter().flat_map(|m| parsed.runs(m)).collect();
    let expected = [
        ("Thinking", "plan".to_owned()),
        (
            "OpaqueThinking",
            json!({"type":"thinking","thinking":"","signature":"opaque"}).to_string(),
        ),
        ("Prose", "a".into()),
        ("InlineThinking", "b".into()),
        ("Prose", "c".into()),
        ("ProviderToolCall", search.to_string()),
        ("ProviderToolResult", found.to_string()),
        (
            "RedactedThinking",
            json!({"type":"redacted_thinking","data":"d"}).to_string(),
        ),
        ("ProviderUnknown", custom.to_string()),
    ];
    let typed = expected.map(|(kind, text)| (Some(kind.to_owned()), text));
    assert_eq!(blocks[..9], typed);
    assert_eq!(blocks[9..], [(None, "d".into()), (None, "e".into())]);
    let indexes: Vec<_> = messages[1..]
        .iter()
        .flat_map(|m| m.runs.iter().map(|run| run.provider_index))
        .collect();
    assert_eq!(indexes[..9], [0, 1, 4, 4, 4, 7, 8, 9, 10].map(Some));
    assert_eq!(
        parsed.json(&messages[1].runs[0].extra_hash),
        json!({"signature":"sig"})
    );
    assert_eq!(
        parsed.json(&messages[3].runs[0].extra_hash),
        json!({"citations":[{"url":"u"}]})
    );
    let calls: Vec<_> = messages.iter().flat_map(|m| &m.calls).collect();
    assert_eq!(
        parsed.read(&calls[0].content_hash),
        "read\n{\"a\":2,\"z\":1}"
    );
    assert_eq!((calls[0].provider_id.as_str(), calls[0].index), ("call", 5));
    assert_eq!(calls[0].provider_type.as_deref(), Some("tool_use"));
    assert_eq!(
        parsed.json(&calls[0].extra_hash),
        json!({"caller":"direct"})
    );
    assert_eq!(parsed.read(&calls[1].content_hash), "list\n{}");
    assert_eq!(messages[6].runs[0].provider_id.as_deref(), Some("srv"));
    assert_eq!(messages[7].tool_call_id.as_deref(), Some("srv"));
    assert_eq!(
        text(
            &parsed.db,
            "SELECT kind FROM step WHERE kind LIKE '%Thinking' ORDER BY position"
        ),
        [
            "Thinking",
            "OpaqueThinking",
            "InlineThinking",
            "RedactedThinking",
            "InlineThinking"
        ]
    );
    Ok(())
}

#[test]
fn every_provider_block_type_has_a_kind() -> Result<()> {
    let kinds = [
        ("mcp_tool_use", "ProviderToolCall"),
        ("web_fetch_tool_result", "ProviderToolResult"),
        ("code_execution_tool_result", "ProviderToolResult"),
        ("bash_code_execution_tool_result", "ProviderToolResult"),
        (
            "text_editor_code_execution_tool_result",
            "ProviderToolResult",
        ),
        ("tool_search_tool_result", "ProviderToolResult"),
        ("mcp_tool_result", "ProviderToolResult"),
        ("advisor_tool_result", "ProviderToolResult"),
        ("compaction", "ProviderCompaction"),
        ("fallback", "ProviderFallback"),
        ("document", "ProviderDocument"),
        ("search_result", "ProviderSearchResult"),
        ("container_upload", "ProviderContainer"),
        ("browser_state", "ProviderBrowserState"),
        ("tool_reference", "ProviderToolReference"),
    ];
    let blocks: Vec<_> = kinds
        .iter()
        .map(|(name, _)| json!({"type":name,"id":"i","tool_use_id":"i"}))
        .collect();
    let parsed = Parsed::new(&json!({"messages":[user(json!("go")), assistant(json!(blocks))]}))?;
    for (message, (name, kind)) in parsed.request.messages[1..].iter().zip(kinds) {
        let run = &message.runs[0];
        assert_eq!(run.kind.as_deref(), Some(kind));
        assert_eq!(run.provider_type.as_deref(), Some(name));
        assert_eq!(run.provider_id.is_some(), kind == "ProviderToolCall");
        assert_eq!(message.tool_call_id.is_some(), kind == "ProviderToolResult");
    }
    Ok(())
}

#[test]
fn request_fields_are_separated_and_credentials_redacted() -> Result<()> {
    let tools = json!([{"name":"read","input_schema":{}}]);
    let thread = json!({"type":"continue","previous_message_id":"msg_1"});
    let parsed = Parsed::new(&json!({
        "model":"asked", "max_tokens":64, "tools":tools, "thread":thread,
        "mcp_servers":[{"name":"docs","authorization_token":"secret-mcp-token"}],
        "messages":[{"role":"user","content":"hi","label":"x"}]
    }))?;
    let request = &parsed.request;
    assert_eq!(request.model.as_deref(), Some("asked"));
    assert_eq!(parsed.json(&request.tools), tools);
    assert_eq!(parsed.json(&request.provider_context), thread);
    let reference = request.thread.as_ref().unwrap();
    assert_eq!(reference.kind, "continue");
    assert_eq!(reference.previous_message_id.as_deref(), Some("msg_1"));
    assert_eq!(reference.object, thread);
    assert_eq!(
        parsed.json(&request.params),
        json!({"max_tokens":64,"mcp_servers":[{"name":"docs","authorization_token":"[REDACTED]"}]})
    );
    assert_eq!(
        parsed.json(&request.extra_hash),
        json!({"messages":[{"label":"x"}]})
    );
    for hash in text(&parsed.db, "SELECT hash FROM blob") {
        assert!(!parsed.read(&hash).contains("secret-mcp-token"));
    }
    Ok(())
}

#[test]
fn moving_cache_markers_changes_no_content_and_adds_no_steps() -> Result<()> {
    let marker = json!({"type":"ephemeral"});
    let mark = |block: &mut Value| block["cache_control"] = marker.clone();
    let plain = json!({"messages":[
        user(json!([{"type":"text","text":"look"}, image()])),
        assistant(json!([
            {"type":"text","text":"ok"},
            {"type":"server_tool_use","id":"srv","name":"web_search","input":{}},
            {"type":"web_search_tool_result","tool_use_id":"srv","content":[]},
            {"type":"tool_use","id":"c","name":"read","input":{"cache_control":{"type":"ephemeral"}}}
        ])),
        user(json!([{"type":"tool_result","tool_use_id":"c","content":[
            {"type":"text","text":"{\"cache_control\":1}"}, image()
        ]}])),
        user(json!([{"type":"text","text":"next"}]))
    ]});
    let mut marked = vec![plain.clone()];
    for path in [
        "/messages/0/content/0",
        "/messages/0/content/1",
        "/messages/1/content/0",
        "/messages/1/content/1",
        "/messages/1/content/2",
        "/messages/1/content/3",
        "/messages/2/content/0",
        "/messages/2/content/0/content/0",
        "/messages/2/content/0/content/1",
        "/messages/3/content/0",
    ] {
        let mut body = plain.clone();
        mark(body.pointer_mut(path).unwrap());
        marked.push(body);
    }
    let (dir, mut writer, db) = store()?;
    let steps = "step WHERE kind != 'UserContext'";
    for (index, body) in marked.iter().enumerate() {
        let id = Uuid::from_u128(A.as_u128() + 16 + index as u128);
        upload(&mut writer, id, MESSAGES, body.to_string().as_bytes())?;
        assert_eq!(
            (count(&db, "session"), count(&db, steps)),
            (1, 7),
            "{index}"
        );
    }
    writer.close()?;
    let hashes = |request: &Request| -> Vec<String> {
        let messages = request.messages.iter();
        messages
            .flat_map(|m| {
                let runs = m.runs.iter().map(|run| &run.content_hash);
                let calls = m.calls.iter().map(|call| &call.content_hash);
                std::iter::once(&m.content_hash).chain(runs).chain(calls)
            })
            .cloned()
            .collect()
    };
    fn leftover(request: &Request) -> Vec<&str> {
        let messages = request.messages.iter();
        messages
            .flat_map(|m| {
                let runs = m.runs.iter().map(|run| &run.extra_hash);
                let calls = m.calls.iter().map(|call| &call.extra_hash);
                std::iter::once(&m.extra_hash).chain(runs).chain(calls)
            })
            .filter_map(|hash| hash.as_deref())
            .collect()
    }
    let first = request(&db, 2);
    assert_eq!(first.cache_retention, None);
    assert!(leftover(&first).is_empty());
    let call = &first.messages[4].calls[0];
    assert_eq!(
        blob(&dir, &db, &call.content_hash),
        "read\n{\"cache_control\":{\"type\":\"ephemeral\"}}"
    );
    for index in 1..marked.len() as i64 {
        let later = request(&db, index * 4 + 2);
        assert_eq!(hashes(&later), hashes(&first));
        assert_eq!(later.cache_retention.as_deref(), Some("short"));
        let hashes = leftover(&later);
        assert_eq!(hashes.len(), 1, "{index}");
        let found = blob(&dir, &db, hashes[0]);
        let kept: Value = serde_json::from_str(&found)?;
        let expected = match index {
            1 => json!({"content":[{"cache_control":marker},{}]}),
            2 => json!({"content":[{},{"cache_control":marker}]}),
            8 => json!({"content":[{"cache_control":marker},{}]}),
            9 => json!({"content":[{},{"cache_control":marker}]}),
            10 => json!({"content":[{"cache_control":marker}]}),
            _ => json!({"cache_control":marker}),
        };
        assert_eq!(kept, expected, "{index}");
    }
    Ok(())
}

#[test]
fn cache_retention_reads_only_marker_positions() -> Result<()> {
    let hour = json!({"type":"ephemeral","ttl":"1h"});
    let hi = user(json!("hi"));
    let block = json!([{"type":"text","text":"x","cache_control":hour}]);
    let result = json!([{"type":"tool_result","tool_use_id":"a","content":block}]);
    let input = json!({"cache_control":hour});
    let quoted = json!([{"type":"tool_use","id":"a","name":"n","input":input}]);
    for (body, expected) in [
        (json!({"cache_control":hour,"messages":[hi]}), Some("long")),
        (json!({"system":block,"messages":[hi]}), Some("long")),
        (
            json!({"tools":[{"name":"n","cache_control":hour}],"messages":[hi]}),
            Some("long"),
        ),
        (json!({"messages":[user(block.clone())]}), Some("long")),
        (json!({"messages":[user(result)]}), Some("long")),
        (
            json!({"metadata":input,"messages":[hi, assistant(quoted)]}),
            None,
        ),
    ] {
        let parsed = Parsed::new(&body)?;
        assert_eq!(
            parsed.request.cache_retention.as_deref(),
            expected,
            "{body}"
        );
    }
    Ok(())
}

#[test]
fn instructions_open_side_and_compaction_turns_only_when_they_start_a_block() -> Result<()> {
    let compact = "CRITICAL: Respond with TEXT ONLY.\nYour task is to create a detailed summary \
                   of the conversation so far";
    let side = "[SUGGESTION MODE: suggest]";
    let reminder = json!({"type":"text","text":"<system-reminder>r</system-reminder>"});
    let result = json!({"type":"tool_result","tool_use_id":"a","content":"out"});
    let block = |text: &str| json!({"type":"text","text":text});
    for (content, kind, compaction, side_turn, opens) in [
        (json!(compact), "compaction", true, false, None),
        (
            json!([reminder, block(compact)]),
            "compaction",
            true,
            false,
            None,
        ),
        (
            json!([result, block(compact)]),
            "compaction",
            true,
            false,
            Some(true),
        ),
        (json!([reminder, block(side)]), "side", false, true, None),
        (json!([image(), block(side)]), "side", false, true, None),
        (
            json!([{"type":"custom","text":"/compact"}]),
            "work",
            false,
            false,
            None,
        ),
        (
            json!([result, block(side)]),
            "work",
            false,
            false,
            Some(false),
        ),
        (
            json!(format!("Is \"{compact}\" right?")),
            "work",
            false,
            false,
            None,
        ),
        (
            json!([block(&format!("Quoted: {side}"))]),
            "work",
            false,
            false,
            None,
        ),
    ] {
        let parsed = Parsed::new(&json!({"messages":[user(content.clone())]}))?;
        let message = parsed.request.messages.last().unwrap();
        assert_eq!(message.compaction_turn, compaction, "{content}");
        assert_eq!(message.side_turn, side_turn, "{content}");
        assert_eq!(message.opens_turn, opens, "{content}");
        let turns = text(
            &parsed.db,
            "SELECT kind FROM turn ORDER BY seq DESC LIMIT 1",
        );
        assert_eq!(turns, [kind], "{content}");
    }
    Ok(())
}

#[test]
fn quoted_compaction_markers_open_work_turns() -> Result<()> {
    let history = [
        user(json!(
            "The conversation history before this point was compacted into the following \
             summary:\n\n<summary>\n## Goal\n- `<think>`, `<conversation>`, and `<summary>` \
             delimiters inside tool output stay content.\n</summary>"
        )),
        user(json!("Please check the fix")),
        assistant(json!([
            {"type":"thinking","thinking":"plan","signature":"sig"},
            {"type":"text","text":"Hello"},
            {"type":"tool_use","id":"call_1","name":"read","input":{"path":"a.txt"}}
        ])),
        user(json!([{"type":"tool_result","tool_use_id":"call_1","content":"out"}])),
        assistant(json!("Summary.")),
        user(json!(
            "Does the instruction contain \"Your task is to create a detailed \
             summary of the conversation so far\"?"
        )),
    ];
    let compaction = json!({
        "system":"You are a context summarization assistant.",
        "messages":[user(json!(
            "<conversation>\n[User]: run `ls\n[Assistant]: done\n</conversation>\n\n\
             Create a structured context checkpoint summary."
        ))]
    });
    let (dir, mut writer, db) = store()?;
    let requests = [
        json!({"messages":history[..2]}),
        json!({"messages":history[..4]}),
        json!({"messages":history}),
        compaction,
    ];
    for (index, body) in requests.iter().enumerate() {
        let id = Uuid::from_u128(A.as_u128() + 16 + index as u128);
        upload(&mut writer, id, MESSAGES, body.to_string().as_bytes())?;
    }
    writer.close()?;
    let turns = "SELECT kind FROM turn WHERE kind != 'history' ORDER BY rowid";
    assert_eq!(text(&db, turns), ["work", "work", "compaction"]);
    assert_eq!(count(&db, "step WHERE kind='CompactionSummary'"), 1);
    assert_eq!(
        count(
            &db,
            "step WHERE kind='ToolResult' AND parent_id IS NOT NULL"
        ),
        1
    );
    assert_eq!(count(&db, "capture_issue"), 0);
    assert!(verify(dir.path())?.problems.is_empty());
    Ok(())
}

#[test]
fn claude_code_group_attributes_do_not_merge_conversations() -> Result<()> {
    let (_dir, mut writer, db) = store()?;
    for (index, (content, device, account, marker)) in [
        (json!("main work"), "device-a", "account", "cc_version=2;"),
        (
            json!("helper work"),
            "device-a",
            "account",
            "cc_version=2; cc_is_subagent=true;",
        ),
        (
            json!("other device work"),
            "device-b",
            "account",
            "cc_version=2;",
        ),
        (
            json!("other account work"),
            "device-a",
            "other",
            "cc_version=2;",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let metadata =
            json!({"session_id":"claude-session","device_id":device,"account_uuid":account});
        let body = json!({
            "metadata":{"user_id":metadata.to_string()},
            "system":[{"type":"text","text":format!("x-anthropic-billing-header: {marker}")}],
            "messages":[user(content)]
        });
        let id = Uuid::from_u128(A.as_u128() + 16 + index as u128);
        upload(&mut writer, id, MESSAGES, body.to_string().as_bytes())?;
    }
    let groups = "SELECT group_session_id||'|'||group_device_id||'|'||group_account_uuid||'|'||
                  harness_role FROM session ORDER BY 1";
    assert_eq!(
        text(&db, groups),
        [
            "claude-session|device-a|account|main",
            "claude-session|device-a|account|subagent",
            "claude-session|device-a|other|main",
            "claude-session|device-b|account|main",
        ]
    );
    let custom = json!({
        "metadata":{"user_id":json!({"session_id":"x"}).to_string()},
        "system":[{"type":"custom","text":"x-anthropic-billing-header: cc_is_subagent=true;"}],
        "messages":[user(json!("hi"))]
    });
    assert_eq!(Parsed::new(&custom)?.request.group.unwrap().role, "main");
    for user_id in [json!("not json"), json!("{}"), json!({"session_id":"x"})] {
        let body = json!({"metadata":{"user_id":user_id},"messages":[user(json!("hi"))]});
        assert_eq!(Parsed::new(&body)?.request.group, None);
    }
    Ok(())
}

#[test]
fn only_generation_requests_become_conversations() -> Result<()> {
    let chat = json!({"messages":[user(json!("hi"))]}).to_string();
    for (path, body, sessions) in [
        ("/v1/messages/count_tokens?beta=true", chat.as_str(), 0),
        ("/v1/messages/batches", r#"{"requests":[]}"#, 0),
        ("/v1/messages?beta=true", chat.as_str(), 1),
        ("/api/v1/messages", chat.as_str(), 1),
        ("/custom", chat.as_str(), 1),
    ] {
        let (_dir, mut writer, db) = store()?;
        upload(&mut writer, A, path, body.as_bytes())?;
        assert_eq!(count(&db, "session"), sessions, "{path}");
        assert_eq!(count(&db, "capture_issue"), 0, "{path}");
        assert_eq!(count(&db, "parsed_change"), 4, "{path}");
    }
    Ok(())
}

#[test]
fn malformed_requests_leave_one_issue_and_no_turn() -> Result<()> {
    let result = |block: Value| json!({"messages":[user(json!([block]))]}).to_string();
    let call = |block: Value| json!({"messages":[assistant(json!([block]))]}).to_string();
    for body in [
        "{".into(),
        "{}".into(),
        json!({"messages":[]}).to_string(),
        json!({"messages":[],"thread":{"type":"create"}}).to_string(),
        json!({"messages":[],"thread":{"type":"create","previous_message_id":"m"}}).to_string(),
        json!({"messages":[],"thread":{"type":"continue","previous_message_id":" "}}).to_string(),
        json!({"messages":[user(json!([]))]}).to_string(),
        json!({"messages":[user(json!([image(), {"type":"text"}]))]}).to_string(),
        result(
            json!({"type":"tool_result","tool_use_id":"a","content":[image(), {"type":"text"}]}),
        ),
        json!({"messages":[{"role":"tool","content":"x"}]}).to_string(),
        json!({"messages":[user(json!("kept")), user(Value::Null)]}).to_string(),
        result(json!({"text":"no type"})),
        result(json!({"type":"text"})),
        result(json!({"type":"tool_result","content":"x"})),
        result(json!({"type":"tool_result","tool_use_id":"a","content":{}})),
        call(json!({"type":"tool_use","name":"read","input":{}})),
        call(json!({"type":"tool_use","id":"a","input":{}})),
    ] {
        let (dir, mut writer, db) = store()?;
        upload(&mut writer, A, MESSAGES, body.as_bytes())?;
        writer.close()?;
        assert!(matches!(
            inputs(&db, 2).as_slice(),
            [
                ParsedEvent::RequestComplete { request: None, .. },
                ParsedEvent::CaptureIssue { .. }
            ]
        ));
        assert_eq!(
            count(&db, "capture_issue WHERE stage='request'"),
            1,
            "{body}"
        );
        assert_eq!(
            (count(&db, "session"), count(&db, "turn")),
            (0, 0),
            "{body}"
        );
        assert!(verify(dir.path())?.problems.is_empty());
    }
    let resumed = json!({"messages":[],"thread":{"type":"continue","previous_message_id":"m"}});
    assert!(Parsed::new(&resumed)?.request.messages.is_empty());
    Ok(())
}

#[test]
fn text_without_content_leaves_no_steps_and_does_not_stop_matching() -> Result<()> {
    let marker = json!({"type":"ephemeral"});
    for empty in [
        json!("<think></think>"),
        json!(" \n"),
        json!([{"type":"text","text":"<think></think>","citations":[]}]),
        json!([{"type":"text","text":"<think></think>","cache_control":marker}]),
        json!([{"type":"text","text":" \n","cache_control":marker}]),
    ] {
        let history = [
            user(json!("one")),
            assistant(empty.clone()),
            user(json!("two")),
            assistant(json!("answer")),
            user(json!("three")),
        ];
        let (dir, mut writer, db) = store()?;
        for (index, length) in [1, 3, 5, 5].into_iter().enumerate() {
            let id = Uuid::from_u128(A.as_u128() + 16 + index as u128);
            let body = json!({"messages":history[..length]}).to_string();
            upload(&mut writer, id, MESSAGES, body.as_bytes())?;
        }
        writer.close()?;
        assert_eq!(count(&db, "session"), 1, "{empty}");
        assert_eq!(
            text(
                &db,
                "SELECT kind FROM step WHERE kind != 'UserContext' ORDER BY rowid"
            ),
            ["UserMessage", "UserMessage", "Prose", "UserMessage"],
            "{empty}"
        );
        assert_eq!(count(&db, "capture_issue"), 0);
        assert!(verify(dir.path())?.problems.is_empty());
    }
    Ok(())
}

#[test]
fn blank_system_text_creates_no_section() -> Result<()> {
    for (system, expected) in [
        (json!(" \n"), vec![]),
        (
            json!([{"type":"text","text":" \n","cache_control":{}}]),
            vec![],
        ),
        (
            json!([{"type":"text","text":""},{"type":"text","text":"real"}]),
            vec!["real"],
        ),
    ] {
        let parsed = Parsed::new(&json!({"system":system,"messages":[user(json!("hi"))]}))?;
        let stored: Vec<_> = text(
            &parsed.db,
            "SELECT content_hash FROM section WHERE kind='SystemPrompt'",
        )
        .iter()
        .map(|hash| parsed.read(hash))
        .collect();
        assert_eq!(stored, expected, "{system}");
    }
    Ok(())
}
