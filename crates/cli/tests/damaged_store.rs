use std::fs;
use std::path::Path;
use std::process::Output;

use anyhow::Result;
use rusqlite::Connection;
use serde_json::json;
use tempfile::tempdir;
use threadline_store::{CaptureIssue, ConversationStore, IssueKind, Store, raw};
use uuid::Uuid;

mod common;
use common::{assert_error, cli, stdout};
#[path = "common/events.rs"]
mod events;
use events::{append, start_with_encodings};

const ID: &str = "01930000-0000-7000-8000-000000000001";

/// Fills a store so that every reading command has something to show.
/// Returns the hash of the recorded text.
fn recorded(root: &Path) -> Result<String> {
    let mut store = ConversationStore::open(root)?;
    start_with_encodings(&mut store, ID, json!([]))?;
    let chunk = json!({"offset": 0, "bytes": 4});
    append(&mut store, ID, 1, raw::REQUEST_CHUNK, chunk, Some(b"body"))?;
    let complete = json!({"bytes": 4});
    append(&mut store, ID, 2, raw::REQUEST_COMPLETE, complete, None)?;
    let issue = CaptureIssue {
        ts_us: 1,
        stage: "request",
        kind: IssueKind::Unparsed,
        detail: "invalid JSON",
        candidates: vec![],
    };
    store.record_issue(Uuid::parse_str(ID)?, 3, issue, None)?;
    store.close()?;

    let hash = Store::open(root)?.put("text", b"hello")?;
    Connection::open(root.join("store.db"))?.execute_batch(&format!(
        "INSERT INTO session(session_id,started_ts_us,last_ts_us) VALUES ('s',1,1);
         INSERT INTO turn(turn_id,session_id,seq,kind,status,started_ts_us)
         VALUES ('t','s',0,'work','completed',1);
         INSERT INTO step(step_id,turn_id,session_id,seq,kind,direction,provenance,content_hash,exchange_id)
         VALUES ('open','t','s',0,'UserContext','request','observed',NULL,'x'),
                ('answer','t','s',1,'Prose','response','observed','{hash}','x');
         INSERT INTO section(section_id,step_id,position,kind,content_hash)
         VALUES ('prompt','open',0,'SystemPrompt','{hash}');
         INSERT INTO context_entry(context_entry_id,step_id,position,kind,target_id,content_hash,provenance)
         VALUES ('e','open',0,'Prose','answer','{hash}','recalled');"
    ))?;
    Ok(hash)
}

fn read_all(root: &Path, hash: &str) -> Vec<Output> {
    let step = format!("$Prose:answer:{hash}");
    let section = format!("$SystemPrompt:prompt:{hash}");
    let commands: [&[&str]; 18] = [
        &["exchange", "list"],
        &["exchange", "show", "--exchange-id", ID],
        &[
            "exchange",
            "content",
            "--exchange-id",
            ID,
            "--direction",
            "request",
        ],
        &["store", "verify"],
        &["store", "stats"],
        &["store", "stats", "--day", "1970-01-01"],
        &["session", "list"],
        &["session", "stats", "--session-id", "s"],
        &["step", "list"],
        &["step", "search", "hello"],
        &["step", "content", &step],
        &["section", "content", &section],
        &["turn", "list"],
        &["turn", "list", "--session-id", "s"],
        &["turn", "show", "--turn-id", "t"],
        &["turn", "context", "--turn-id", "t"],
        &["turn", "sections", "--turn-id", "t"],
        &["turn", "steps", "--from-step", &step],
    ];
    commands.map(|args| cli(root, args)).into()
}

#[test]
fn every_reading_command_rejects_a_damaged_or_unsupported_schema() -> Result<()> {
    for (sql, error) in [
        ("DROP TABLE context_entry", "invalid store tables"),
        ("DROP INDEX turn_by_session", "invalid store indexes"),
        (
            "UPDATE meta SET value = 'unsupported' WHERE key = 'schema_version'",
            "unsupported Threadline schema",
        ),
    ] {
        let dir = tempdir()?;
        let root = dir.path();
        let hash = recorded(root)?;
        let path = root.join("store.db");
        Connection::open(&path)?.execute_batch(sql)?;
        fs::remove_file(root.join("writer.lock"))?;
        let before = fs::read(&path)?;
        for output in read_all(root, &hash) {
            assert_error(output, 1, error);
        }
        assert_eq!(fs::read(&path)?, before);
        assert!(!root.join("writer.lock").exists());
    }
    Ok(())
}

#[test]
fn reading_commands_do_not_depend_on_the_checkpoint() -> Result<()> {
    let dir = tempdir()?;
    let root = dir.path();
    let hash = recorded(root)?;
    let contents = || -> Vec<_> { read_all(root, &hash).into_iter().map(stdout).collect() };
    let expected = contents();
    assert!(expected.iter().all(|output| !output.is_empty()));
    let db = Connection::open(root.join("store.db"))?;
    db.execute("UPDATE checkpoint SET state=x'00'", [])?;
    // The second attempt also shows that the first released the writer lock.
    for _ in 0..2 {
        let error = ConversationStore::open(root).err().unwrap();
        assert!(
            error
                .to_string()
                .contains("invalid conversation checkpoint"),
            "{error:#}"
        );
        assert_eq!(contents(), expected);
    }
    Ok(())
}
