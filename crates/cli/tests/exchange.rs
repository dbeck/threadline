use std::path::Path;
use std::process::{Command, Output};

use anyhow::Result;
use rusqlite::Connection;
use serde_json::{Value, json};
use threadline_store::{CaptureStore, EventBlob, EventRecord, Store};
use uuid::Uuid;

#[path = "../../../tests/encoding.rs"]
mod encoding;
use encoding::encode;

const BIN: &str = env!("CARGO_BIN_EXE_threadline");
const ID: &str = "01930000-0000-7000-8000-000000000001";
const NEWER: &str = "01930000-0000-7000-8000-000000000002";

fn exchange(root: &Path, args: &[&str]) -> Output {
    Command::new(BIN)
        .arg("--store")
        .arg(root)
        .arg("exchange")
        .args(args)
        .output()
        .unwrap()
}

fn success(output: Output) -> Vec<u8> {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stderr.is_empty());
    output.stdout
}

fn fails(output: Output, code: i32) {
    assert_eq!(output.status.code(), Some(code), "{output:?}");
    assert!(output.stdout.is_empty());
    assert!(!output.stderr.is_empty());
}

fn append(
    store: &mut CaptureStore,
    id: &str,
    sequence: u64,
    kind: &str,
    payload: Value,
    bytes: Option<&[u8]>,
) -> Result<()> {
    let Value::Object(payload) = payload else {
        panic!("expected object")
    };
    store.append(EventRecord {
        exchange_id: Uuid::parse_str(id)?,
        sequence,
        ts_us: -5 - (sequence / 2) as i64,
        type_name: kind,
        payload,
        blob: bytes.map(|bytes| EventBlob {
            role: "chunk",
            kind: "chunk",
            bytes,
        }),
    })
}

fn start(store: &mut CaptureStore, id: &str) -> Result<()> {
    start_with_encodings(store, id, json!(["identity", [254], "gzip"]))
}

fn start_with_encodings(store: &mut CaptureStore, id: &str, encodings: Value) -> Result<()> {
    append(
        store,
        id,
        0,
        "raw_request_started",
        json!({
            "method": "POST",
            "path": "/messages",
            "content_headers": {
                "content_type": [255, 65],
                "content_encoding": encodings,
                "content_length": null
            }
        }),
        None,
    )
}

fn recorded(root: &Path) -> Result<()> {
    let mut store = CaptureStore::open(root)?;
    start(&mut store, ID)?;
    for (i, bytes) in [b"abc", b"abc", b"xyz"].into_iter().enumerate() {
        append(
            &mut store,
            ID,
            i as u64 + 1,
            "raw_request_chunk",
            json!({"offset": i * 3, "bytes": 3}),
            Some(bytes),
        )?;
    }
    append(
        &mut store,
        ID,
        4,
        "raw_request_complete",
        json!({"bytes": 9}),
        None,
    )?;
    append(
        &mut store,
        ID,
        5,
        "raw_failed",
        json!({
            "cause": "upstream_connect", "provider_status": null, "proxy_status": 502,
            "body": {"request_bytes": 9, "response_bytes": 0, "request_complete": true}
        }),
        None,
    )?;
    start(&mut store, NEWER)
}

fn request(root: &Path) -> Output {
    exchange(
        root,
        &[
            "content",
            "--exchange-id",
            ID,
            "--direction",
            "request",
            "--allow-partial",
        ],
    )
}

#[test]
fn lists_by_id_and_preserves_every_occurrence_in_sequence_order() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path();
    recorded(root)?;
    std::fs::remove_file(root.join("writer.lock"))?;
    let recent = format!("{NEWER}\t-5\tPOST\t/messages\tinterrupted\t-\t-\t-\t0\t0\tno\n");
    let older = format!("{ID}\t-5\tPOST\t/messages\tfailed\tupstream_connect\t-\t502\t9\t0\tyes\n");
    assert_eq!(
        success(exchange(root, &["list"])),
        format!("{recent}{older}").as_bytes()
    );
    assert_eq!(
        success(exchange(root, &["list", "--limit", "1"])),
        recent.as_bytes()
    );

    let output = Command::new(BIN)
        .args(["exchange", "show", "--exchange-id", ID, "--store"])
        .arg(root)
        .output()?;
    let lines = String::from_utf8(success(output))?;
    assert!(lines.ends_with('\n'));
    let events: Vec<Value> = lines
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()?;
    assert_eq!(events.len(), 6);
    for (i, event) in events.iter().enumerate() {
        assert_eq!(event["event_id"], format!("{ID}:{i:020}"));
        assert_eq!(event["exchange_id"], ID);
        assert_eq!(event["ts_us"], -5 - (i / 2) as i64);
        assert_eq!(event["sequence"], i);
        assert_eq!(event["payload"]["sequence"], i);
    }
    assert_eq!(
        events[0]["payload"]["content_headers"],
        json!({
            "content_type": [255, 65], "content_encoding": ["identity", [254], "gzip"], "content_length": null
        })
    );
    assert_eq!(events[1]["blobs"], events[2]["blobs"]);
    assert_ne!(events[2]["blobs"], events[3]["blobs"]);
    assert_eq!(success(request(root)), b"abcabcxyz");
    assert!(!root.join("writer.lock").exists());
    Ok(())
}

#[test]
fn default_limit_selects_the_twenty_newest_ids() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let mut store = CaptureStore::open(tmp.path())?;
    for n in 1..=21 {
        start(&mut store, &format!("01930000-0000-7000-8000-{n:012}"))?;
    }
    let list = String::from_utf8(success(exchange(tmp.path(), &["list"])))?;
    assert_eq!(list.lines().count(), 20);
    assert!(list.starts_with("01930000-0000-7000-8000-000000000021\t"));
    assert!(list.lines().last().unwrap().starts_with(NEWER));
    Ok(())
}

#[test]
fn distinguishes_usage_lookup_and_eligibility_errors_without_creating_a_store() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let absent = tmp.path().join("absent");
    for args in [
        &["list", "--limit", "0"][..],
        &["list", "--limit", "9223372036854775808"],
        &["show", "--exchange-id", "bad"],
        &[
            "show",
            "--exchange-id",
            "01930000-0000-4000-8000-000000000001",
        ],
        &["content", "--exchange-id", ID, "--direction", "both"],
        &["content", "--exchange-id", ID],
        &["list", "--decode"],
        &[
            "content",
            "--exchange-id",
            ID,
            "--direction",
            "request",
            "--decode=true",
        ],
    ] {
        fails(exchange(&absent, args), 2);
    }
    fails(Command::new(BIN).args(["exchange", "list"]).output()?, 2);
    fails(exchange(&absent, &["list"]), 1);
    assert!(!absent.exists());
    let empty = tmp.path().join("empty");
    let _writer = CaptureStore::open(&empty)?;
    assert!(success(exchange(&empty, &["list"])).is_empty());
    fails(exchange(&empty, &["show", "--exchange-id", ID]), 1);
    fails(request(&empty), 1);

    let legacy = tmp.path().join("legacy");
    drop(Store::open(&legacy)?);
    fails(exchange(&legacy, &["list"]), 1);
    for sql in [
        "UPDATE meta SET value='other' WHERE key='capture_format'",
        "CREATE TABLE session(id TEXT)",
        "INSERT INTO turn(turn_id,session_id,seq,kind,status,started_ts_us) VALUES ('t','s',0,'work','open',0)",
    ] {
        let mixed = tempfile::tempdir()?;
        let root = mixed.path();
        recorded(root)?;
        Connection::open(root.join("store.db"))?.execute_batch(sql)?;
        std::fs::remove_file(root.join("writer.lock"))?;
        fails(exchange(root, &["list"]), 1);
        fails(exchange(root, &["show", "--exchange-id", ID]), 1);
        fails(request(root), 1);
        assert!(!root.join("writer.lock").exists());
    }
    Ok(())
}

#[test]
fn rejects_invalid_metadata_even_outside_the_list_limit() -> Result<()> {
    for change in [
        "type='other'",
        "type='raw_response_chunk'",
        "type='raw_request_started'",
        "event_id='invalid'",
        "exchange_id='malformed'",
        "payload=json_set(payload,'$.sequence',9)",
        "payload=json_set(payload,'$.offset',4)",
        "payload=json_set(payload,'$.offset',2)",
        "payload=json_set(payload,'$.bytes',0)",
        "blobs='{}'",
        "blobs=json_set(blobs,'$.extra','bad')",
    ] {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path();
        recorded(root)?;
        let db = Connection::open(root.join("store.db"))?;
        db.execute(
            &format!("UPDATE event SET {change} WHERE event_id=?1"),
            [format!("{ID}:{:020}", 2)],
        )?;
        fails(exchange(root, &["list", "--limit", "1"]), 1);
        fails(exchange(root, &["show", "--exchange-id", ID]), 1);
        fails(request(root), 1);
    }
    Ok(())
}

#[test]
fn a_consistent_prefix_still_requires_the_declared_blob_length() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path();
    let mut store = CaptureStore::open(root)?;
    start(&mut store, ID)?;
    append(
        &mut store,
        ID,
        1,
        "raw_request_chunk",
        json!({"offset": 0, "bytes": 3}),
        Some(b"abc"),
    )?;
    append(
        &mut store,
        ID,
        2,
        "raw_request_chunk",
        json!({"offset": 3, "bytes": 4}),
        Some(b"xyz"),
    )?;
    assert!(!success(exchange(root, &["show", "--exchange-id", ID])).is_empty());
    fails(request(root), 1);
    Ok(())
}

#[test]
fn corrupt_last_chunk_never_leaks_a_prefix() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path();
    recorded(root)?;
    let db = Connection::open(root.join("store.db"))?;
    let (hash, path): (String, String) = db.query_row(
        "SELECT hash, path FROM blob JOIN event ON hash=json_extract(blobs,'$.chunk')
         WHERE json_extract(payload,'$.sequence')=3",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let file = root.join("blobs").join(&path);
    db.execute(
        "UPDATE event SET payload=json_set(payload,'$.content_headers.content_encoding',json('[]'))
         WHERE type='raw_request_started'",
        [],
    )?;
    assert_eq!(success(decoded_request(root, false)), b"abcabcxyz");
    std::fs::write(&file, b"bad")?;
    fails(decoded_request(root, true), 1);
    fails(request(root), 1);
    std::fs::remove_file(&file)?;
    fails(request(root), 1);
    std::fs::write(&file, b"xyz")?;
    for change in ["bytes=2", "path='wrong'", "codec='gzip'"] {
        db.execute(&format!("UPDATE blob SET {change} WHERE hash=?1"), [&hash])?;
        fails(request(root), 1);
        db.execute(
            "UPDATE blob SET bytes=3, codec='none', path=?1 WHERE hash=?2",
            [&path, &hash],
        )?;
    }
    db.execute("DELETE FROM blob WHERE hash=?1", [&hash])?;
    fails(request(root), 1);
    assert!(!success(exchange(root, &["show", "--exchange-id", ID])).is_empty());
    Ok(())
}

fn decoded_request(root: &Path, partial: bool) -> Output {
    let mut args = vec![
        "content",
        "--exchange-id",
        ID,
        "--direction",
        "request",
        "--decode",
    ];
    if partial {
        args.push("--allow-partial");
    }
    exchange(root, &args)
}

fn upload(root: &Path, fields: Value, body: &[u8], complete: bool) -> Result<()> {
    let mut store = CaptureStore::open(root)?;
    start_with_encodings(&mut store, ID, fields)?;
    let mut sequence = 1;
    for (index, chunk) in body.chunks(7).enumerate() {
        append(
            &mut store,
            ID,
            sequence,
            "raw_request_chunk",
            json!({"offset": index * 7, "bytes": chunk.len()}),
            Some(chunk),
        )?;
        sequence += 1;
    }
    if complete {
        append(
            &mut store,
            ID,
            sequence,
            "raw_request_complete",
            json!({"bytes": body.len()}),
            None,
        )?;
    }
    Ok(())
}

#[test]
fn invalid_encodings_only_affect_decoding_of_the_selected_body() -> Result<()> {
    for field in [
        json!("unknown"),
        json!("gzip;q=1"),
        json!("g zip"),
        json!("\"gzip\""),
        json!([255]),
    ] {
        let tmp = tempfile::tempdir()?;
        upload(tmp.path(), json!([field]), b"raw", true)?;
        assert_eq!(success(request(tmp.path())), b"raw");
        let output = decoded_request(tmp.path(), false);
        assert!(String::from_utf8_lossy(&output.stderr).contains("Content-Encoding"));
        fails(output, 1);
        let args = [
            "content",
            "--exchange-id",
            ID,
            "--direction",
            "response",
            "--decode",
            "--allow-partial",
        ];
        let response = exchange(tmp.path(), &args);
        assert!(response.status.success());
        assert!(response.stdout.is_empty());
        assert!(String::from_utf8(response.stderr)?.contains("response body is incomplete"));
    }
    Ok(())
}

#[test]
fn late_codec_errors_leave_stdout_empty_even_with_partial_opt_in() -> Result<()> {
    let data = b"data before the broken trailer".repeat(1000);
    let mut corrupt = encode("gzip", &data);
    let crc = corrupt.len() - 8;
    corrupt[crc] ^= 1;
    let mut cases = vec![
        ("gzip, br", encode("br", &corrupt)),
        ("gzip", corrupt),
        ("gzip", b"invalid magic".to_vec()),
        ("gzip", Vec::new()),
    ];
    for coding in ["gzip", "deflate", "br", "zstd"] {
        let mut bytes = encode(coding, &data);
        bytes.pop();
        cases.push((coding, bytes));
    }
    for (coding, bytes) in cases {
        let tmp = tempfile::tempdir()?;
        upload(tmp.path(), json!([coding]), &bytes, true)?;
        assert_eq!(success(request(tmp.path())), bytes);
        for partial in [false, true] {
            fails(decoded_request(tmp.path(), partial), 1);
        }
    }
    Ok(())
}

#[test]
fn incomplete_upload_requires_both_opt_in_and_a_complete_stream() -> Result<()> {
    let mut encoded = encode("gzip", b"observed");
    let tmp = tempfile::tempdir()?;
    upload(tmp.path(), json!(["gzip"]), &encoded, false)?;
    fails(decoded_request(tmp.path(), false), 1);
    let partial = decoded_request(tmp.path(), true);
    assert!(partial.status.success());
    assert_eq!(partial.stdout, b"observed");
    assert_eq!(
        String::from_utf8(partial.stderr)?,
        format!("exchange {ID} request body is incomplete; returning observed prefix\n")
    );
    let broken = tempfile::tempdir()?;
    upload(broken.path(), json!(["gzip"]), b"invalid magic", false)?;
    let refused = decoded_request(broken.path(), false);
    assert!(String::from_utf8_lossy(&refused.stderr).contains("request body is incomplete"));
    fails(refused, 1);
    fails(decoded_request(broken.path(), true), 1);

    encoded.pop();
    let truncated = tempfile::tempdir()?;
    upload(truncated.path(), json!(["gzip"]), &encoded, false)?;
    fails(decoded_request(truncated.path(), true), 1);
    Ok(())
}
