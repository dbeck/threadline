use std::fs;
use std::path::Path;

use rusqlite::{Connection, params};
use tempfile::{TempDir, tempdir};
use threadline_store::Store;

mod common;
use common::{assert_error, cli, stdout};

const NO_TOKENS: &str =
    "tokens  prompt -  completion -  total -  reasoning -  cached -  cache write -\n";

struct Recording {
    dir: TempDir,
    db: Connection,
}

impl Recording {
    /// A store with the turns `t` and `other` of session `s`.
    fn new(kind: &str, status: &str) -> Self {
        let dir = tempdir().unwrap();
        drop(Store::open(dir.path()).unwrap());
        let db = Connection::open(dir.path().join("store.db")).unwrap();
        db.execute(
            "INSERT INTO turn (turn_id, session_id, seq, kind, status, started_ts_us)
             VALUES ('t', 's', 1, ?1, ?2, 5), ('other', 's', 0, 'work', 'completed', 1)",
            [kind, status],
        )
        .unwrap();
        Self { dir, db }
    }

    fn put(&self, content: &[u8]) -> String {
        Store::open(self.dir.path())
            .unwrap()
            .put("text", content)
            .unwrap()
    }

    fn step(&self, seq: i64, exchange: &str, direction: &str, kind: &str, content: Option<&[u8]>) {
        let hash = content.map(|content| self.put(content));
        self.db
            .execute(
                "INSERT INTO step (step_id, turn_id, session_id, seq, kind, direction, provenance,
                                   content_hash, exchange_id)
                 VALUES (?1, 't', 's', ?2, ?3, ?4, 'observed', ?5, ?6)",
                params![format!("step{seq}"), seq, kind, direction, hash, exchange],
            )
            .unwrap();
    }

    fn update(&self, exchange: &str, direction: &str, columns: &str) {
        let sql = format!("UPDATE step SET {columns} WHERE exchange_id = ?1 AND direction = ?2");
        assert_ne!(self.db.execute(&sql, [exchange, direction]).unwrap(), 0);
    }

    fn show(&self, options: &[&str]) -> String {
        let args = [&["turn", "show", "--turn-id", "t"], options].concat();
        String::from_utf8(stdout(cli(self.dir.path(), &args))).unwrap()
    }
}

#[test]
fn shows_requests_and_responses_in_order_and_adds_up_their_tokens() {
    let turn = Recording::new("work", "completed");
    turn.db
        .execute(
            "UPDATE turn SET end_reason = 'stop', ended_ts_us = 90 WHERE turn_id = 't'",
            [],
        )
        .unwrap();
    turn.step(0, "a", "request", "UserContext", None);
    turn.step(1, "a", "request", "UserMessage", Some(b"what is it?"));
    turn.step(2, "a", "response", "Thinking", Some(b"look first"));
    turn.step(
        3,
        "a",
        "response",
        "ToolCall",
        Some(b"read\n{\"path\":\"a\"}"),
    );
    turn.step(4, "b", "request", "ToolResult", Some(b"a fox"));
    turn.step(5, "b", "response", "Prose", Some(b"A fox."));
    turn.update(
        "a",
        "request",
        "user_agent = 'client/1', retry_count = 2, requested_model = 'alias'",
    );
    turn.update(
        "a",
        "response",
        "response_id = 'r1', served_model = 'one', finish_reason = 'tool_calls',
         prompt_tokens = 10, completion_tokens = 5",
    );
    turn.update(
        "b",
        "response",
        "served_model = '', prompt_tokens = 20, completion_tokens = 1, total_tokens = 21,
         cached_tokens = 0",
    );
    let (guide, tools, earlier) = (turn.put(b"guide"), turn.put(b"[]"), turn.put(b"before"));
    turn.db
        .execute_batch(&format!(
            "INSERT INTO section (section_id, step_id, position, kind, content_hash)
             VALUES ('later', 'step0', 1, 'ToolDefinitions', '{tools}'),
                    ('first', 'step0', 0, 'SystemPrompt', '{guide}'),
                    ('empty', 'step0', 2, 'ProviderContext', NULL);
             INSERT INTO step (step_id, turn_id, session_id, kind, direction, provenance,
                               content_hash, exchange_id, total_tokens)
             VALUES ('old', 'other', 's', 'Prose', 'response', 'observed', '{earlier}', 'z', 999);
             INSERT INTO context_entry
                 (context_entry_id, step_id, position, kind, target_id, content_hash, provenance)
             VALUES ('e', 'step0', 0, 'Prose', 'old', '{earlier}', 'recalled');"
        ))
        .unwrap();
    assert_eq!(
        turn.show(&[]),
        "turn t
session s
kind work  sequence 1  status completed  end reason stop
started 5  ended 90
recalled steps 1

request  model alias  retry count 2  user agent client/1
  0 UserContext  -
    SystemPrompt  guide
    ToolDefinitions  []
    ProviderContext  -
  1 UserMessage  what is it?

response r1  model one  finish reason tool_calls
tokens  prompt 10  completion 5  total 15  reasoning -  cached -  cache write -
  2 Thinking  look first
  3 ToolCall  read(path=a)

request  model -  retry count -  user agent -
  4 ToolResult  a fox

response -  model -  finish reason -
tokens  prompt 20  completion 1  total 21  reasoning -  cached 0  cache write -
  5 Prose  A fox.

turn tokens  prompt 30  completion 6  total 36  reasoning -  cached 0  cache write -
"
    );
}

#[test]
fn shortens_content_unless_asked_for_all_of_it() {
    let turn = Recording::new("work", "active");
    let long = "x".repeat(130);
    turn.step(0, "a", "request", "UserMessage", Some(long.as_bytes()));
    turn.step(
        1,
        "a",
        "request",
        "UserMessage",
        Some(b"one\n\x1b[2J\n  0 Prose  fake"),
    );
    let parts = br#"[{"type":"text","text":"see"},{"type":"image_url","image_url":{}}]"#;
    turn.step(2, "a", "request", "UserMessage", Some(parts));
    turn.step(
        3,
        "a",
        "response",
        "ToolCall",
        Some(b"write\n{\"content\":\"text\"}"),
    );
    turn.update("a", "response", "response_id = 'r\n1'");

    let short = turn.show(&[]);
    for line in [
        &format!("  0 UserMessage  {}...", &long[..120]),
        r"  1 UserMessage  one\n\u{1b}[2J\n  0 Prose  fake",
        r"  2 UserMessage  see\n[image_url]",
        "  3 ToolCall  write(content=4 bytes)",
        r"response r\n1  model -  finish reason -",
    ] {
        assert!(short.lines().any(|found| found == line), "{line}: {short}");
    }
    let full = turn.show(&["--full"]);
    for text in [
        &format!("  0 UserMessage  {long}\n"),
        "  1 UserMessage  one\n      \\u{1b}[2J\n        0 Prose  fake\n",
        "  2 UserMessage  see\n      [image_url]\n",
        "  3 ToolCall  write({\"content\":\"text\"})\n",
    ] {
        assert!(full.contains(text), "{text}: {full}");
    }
}

#[test]
fn keeps_json_text_and_shortens_only_attachments() {
    let turn = Recording::new("work", "active");
    let json = r#"[{"type":"text","text":"ok","source":"a.txt"},{"type":"result","value":42}]"#;
    let image = r#"[{"type":"text","text":"see"},{"type":"image_url","image_url":{}}]"#;
    turn.step(0, "a", "request", "UserMessage", Some(image.as_bytes()));
    turn.step(1, "a", "request", "ToolResult", Some(json.as_bytes()));
    turn.step(2, "a", "response", "Prose", Some(json.as_bytes()));
    turn.step(3, "a", "response", "Thinking", Some(image.as_bytes()));
    for (options, shortened) in [
        (&[][..], r"see\n[image_url]"),
        (&["--full"], "see\n      [image_url]"),
    ] {
        let shown = turn.show(options);
        for line in [
            format!("  0 UserMessage  {shortened}\n"),
            format!("  1 ToolResult  {json}\n"),
            format!("  2 Prose  {json}\n"),
            format!("  3 Thinking  {image}\n"),
        ] {
            assert!(shown.contains(&line), "{line}: {shown}");
        }
    }
}

#[test]
fn rejects_unknown_directions_and_sizes_that_do_not_match() {
    for (sql, error) in [
        (
            "UPDATE step SET direction = 'outgoing' WHERE seq = 1",
            "invalid direction \"outgoing\" for step step1",
        ),
        (
            "UPDATE step SET bytes = 9 WHERE seq = 1",
            "step step1: size mismatch",
        ),
        (
            "UPDATE step SET content_hash = NULL, bytes = 6 WHERE seq = 1",
            "step step1: size without content",
        ),
        (
            "UPDATE section SET bytes = 9",
            "section prompt: size mismatch",
        ),
        (
            "UPDATE section SET content_hash = NULL",
            "section prompt: size without content",
        ),
    ] {
        let turn = Recording::new("work", "active");
        turn.step(0, "a", "request", "UserContext", None);
        turn.step(1, "a", "response", "Prose", Some(b"answer"));
        let guide = turn.put(b"guide");
        turn.db
            .execute_batch(&format!(
                "UPDATE step SET bytes = 6 WHERE seq = 1;
                 INSERT INTO section (section_id, step_id, position, kind, content_hash, bytes)
                 VALUES ('prompt', 'step0', 0, 'SystemPrompt', '{guide}', 5);"
            ))
            .unwrap();
        assert!(turn.show(&[]).contains("  1 Prose  answer\n"));
        turn.db.execute_batch(sql).unwrap();
        let output = cli(turn.dir.path(), &["turn", "show", "--turn-id", "t"]);
        assert_error(output, 1, error);
    }
}

#[test]
fn shows_turns_without_steps_or_an_opening_context() {
    let empty = Recording::new("side", "active");
    assert_eq!(
        empty.show(&[]),
        format!(
            "turn t\nsession s\nkind side  sequence 1  status active  end reason -\n\
             started 5  ended -\nrecalled steps -\n\nturn {NO_TOKENS}"
        )
    );
    let history = Recording::new("history", "active");
    history.step(0, "a", "request", "Prose", Some(b"earlier"));
    let shown = history.show(&[]);
    assert!(shown.contains("\nrecalled steps -\n"), "{shown}");
    assert!(
        shown.ends_with(&format!("\n  0 Prose  earlier\n\nturn {NO_TOKENS}")),
        "{shown}"
    );
}

#[test]
fn rejects_unknown_turns_and_unreadable_content() {
    let turn = Recording::new("work", "active");
    let show = |root: &Path, id: &str| cli(root, &["turn", "show", "--turn-id", id]);
    let root = turn.dir.path();
    let message = "no recorded turn matches unknown";
    assert_error(show(root, "unknown"), 1, message);
    assert_error(cli(root, &["turn", "show"]), 2, "--turn-id");
    let missing = root.join("missing");
    assert_error(show(&missing, "t"), 1, "store.db");
    assert!(!missing.exists());

    turn.step(0, "a", "request", "UserMessage", Some(b"question"));
    let hash = turn.put(b"question");
    let path = root.join("blobs").join(
        turn.db
            .query_row("SELECT path FROM blob WHERE hash = ?1", [&hash], |row| {
                row.get::<_, String>(0)
            })
            .unwrap(),
    );
    fs::remove_file(&path).unwrap();
    fs::write(&path, b"replaced").unwrap();
    assert_error(show(root, "t"), 1, &hash);
    fs::remove_file(&path).unwrap();
    assert_error(show(root, "t"), 1, "");
}
