use serde_json::json;

use super::*;
use crate::conversation::ParsedCapture;
use crate::{ConversationStore, EventBlob, EventRecord};

const ID: Uuid = Uuid::from_u128(0x01930000000070008000000000000001);

fn record(sequence: u64, type_name: &str, payload: Value) -> EventRecord<'_> {
    EventRecord {
        exchange_id: ID,
        sequence,
        ts_us: 0,
        type_name,
        payload: payload.as_object().unwrap().clone(),
        blob: None,
    }
}

fn append(store: &mut ConversationStore, event: EventRecord<'_>) -> Result<()> {
    store.apply(
        ParsedCapture::new(event.exchange_id, event.sequence),
        Some(event),
    )?;
    Ok(())
}

fn start(store: &mut ConversationStore) -> Result<()> {
    append(
        store,
        record(
            0,
            REQUEST_STARTED,
            json!({
                "method": "POST", "path": "/",
                "content_headers": {"content_type": null, "content_encoding": [], "content_length": null}
            }),
        ),
    )
}

fn append_chunk(store: &mut ConversationStore, sequence: u64) -> Result<()> {
    let mut event = record(
        sequence,
        REQUEST_CHUNK,
        json!({"offset": sequence - 1, "bytes": 1}),
    );
    event.blob = Some(EventBlob {
        role: "chunk",
        kind: "chunk",
        bytes: b"x",
    });
    append(store, event)
}

#[test]
fn snapshot_pins_both_events_and_blob_registrations() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut store = ConversationStore::open(root.path())?;
    start(&mut store)?;
    snapshot(root.path(), |db| {
        append_chunk(&mut store, 1)?;
        let summary = scan(db, &ID.to_string(), |_, _, _| Ok(()))?;
        assert_eq!(summary.request_bytes, 0);
        assert!(read_blob(db, root.path(), &crate::blobs::hash(b"x")).is_err());
        Ok(())
    })?;
    let mut bytes = Vec::new();
    let complete =
        write_raw_exchange_content(root.path(), ID, RawDirection::Request, true, &mut bytes)?;
    assert!(!complete);
    assert_eq!(bytes, b"x");
    Ok(())
}

#[test]
fn writes_each_occurrence_and_propagates_destination_errors() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut store = ConversationStore::open(root.path())?;
    start(&mut store)?;
    for seq in 1..=32 {
        append_chunk(&mut store, seq)?;
    }
    append(
        &mut store,
        record(33, REQUEST_COMPLETE, json!({"bytes": 32})),
    )?;
    let mut bytes = [0; 32];
    assert!(write_raw_exchange_content(
        root.path(),
        ID,
        RawDirection::Request,
        false,
        &mut bytes[..]
    )?);
    assert_eq!(bytes, [b'x'; 32]);
    let error = write_raw_exchange_content(
        root.path(),
        ID,
        RawDirection::Request,
        false,
        &mut bytes[..3],
    )
    .unwrap_err();
    assert_eq!(
        error.downcast_ref::<io::Error>().unwrap().kind(),
        io::ErrorKind::WriteZero
    );
    Ok(())
}

#[test]
fn rejects_inconsistent_lifecycle_and_terminal_fields() -> Result<()> {
    let response = json!({
        "status": 413, "content_headers": {
            "content_type": null, "content_encoding": [], "content_length": 0
        }
    });
    let summary = json!({"request_bytes": 0, "response_bytes": 0, "request_complete": true});
    let completed = json!({"status": 413, "body": summary});
    let root = tempfile::tempdir()?;
    let mut store = ConversationStore::open(root.path())?;
    start(&mut store)?;
    append(&mut store, record(1, RESPONSE_STARTED, response))?;
    append(&mut store, record(2, REQUEST_COMPLETE, json!({"bytes": 0})))?;
    append(&mut store, record(3, COMPLETED, completed))?;
    let events = raw_exchange_events(root.path(), ID)?;
    assert_eq!(events.len(), 4);
    let db = Connection::open(root.path().join("store.db"))?;
    for (seq, change) in [
        (0, "type='raw_response_started'"),
        (
            0,
            "payload=json_remove(payload,'$.content_headers.content_length')",
        ),
        (
            0,
            "payload=json_set(payload,'$.content_headers.content_encoding',json('[[256]]'))",
        ),
        (1, "type='raw_request_started'"),
        (2, "type='raw_response_started'"),
        (2, "payload=json_set(payload,'$.bytes',1)"),
        (
            3,
            "type='raw_request_complete', payload=json_set(payload,'$.bytes',0)",
        ),
        (3, "payload=json_set(payload,'$.status',200)"),
        (3, "payload=json_set(payload,'$.body.request_bytes',1)"),
        (3, "payload=json_set(payload,'$.body.response_bytes',1)"),
        (
            3,
            "payload=json_set(payload,'$.body.request_complete',json('false'))",
        ),
        (
            3,
            "type='raw_failed', payload=json_set(payload,'$.cause','request_body','$.provider_status',413,'$.proxy_status',502)",
        ),
    ] {
        let event = &events[seq];
        db.execute(
            &format!("UPDATE event SET {change} WHERE event_id=?1"),
            [&event.event_id],
        )?;
        assert!(raw_exchange_events(root.path(), ID).is_err(), "{change}");
        db.execute(
            "UPDATE event SET type=?1, payload=?2 WHERE event_id=?3",
            [
                &event.type_name,
                &event.payload.to_string(),
                &event.event_id,
            ],
        )?;
    }
    append(&mut store, record(4, COMPLETED, events[3].payload.clone()))?;
    assert!(raw_exchange_events(root.path(), ID).is_err());
    db.execute("DELETE FROM event WHERE type='raw_completed'", [])?;
    let mut late = record(3, REQUEST_CHUNK, json!({"offset":0, "bytes":1}));
    late.blob = Some(EventBlob {
        role: "chunk",
        kind: "chunk",
        bytes: b"x",
    });
    append(&mut store, late)?;
    assert!(raw_exchange_events(root.path(), ID).is_err());
    Ok(())
}

#[test]
fn both_content_passes_see_the_same_headers_and_prefix_during_append() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut store = ConversationStore::open(root.path())?;
    start(&mut store)?;
    append_chunk(&mut store, 1)?;
    let mut calls = 0;
    let mut bytes = Vec::new();
    let complete = write_raw_exchange_content_with(
        root.path(),
        ID,
        RawDirection::Request,
        true,
        &mut bytes,
        |method, status, headers, output| {
            assert_eq!(method, "POST");
            assert_eq!(status, None);
            assert!(headers.content_encoding.is_empty());
            calls += 1;
            if calls == 1 {
                append_chunk(&mut store, 2)?;
                append(&mut store, record(3, REQUEST_COMPLETE, json!({"bytes": 2})))?;
            }
            Ok(Box::new(output))
        },
    )?;
    assert!(!complete);
    assert_eq!(calls, 2);
    assert_eq!(bytes, b"x");
    bytes.clear();
    assert!(write_raw_exchange_content(
        root.path(),
        ID,
        RawDirection::Request,
        false,
        &mut bytes
    )?);
    assert_eq!(bytes, b"xx");
    Ok(())
}

#[test]
fn finish_errors_stop_verification_or_fail_after_output() -> Result<()> {
    struct FailOnFinish<'a>(&'a mut dyn Write);
    impl Write for FailOnFinish<'_> {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            self.0.flush()
        }
    }
    impl ContentWriter for FailOnFinish<'_> {
        fn finish(self: Box<Self>) -> io::Result<()> {
            Err(io::Error::other("failed to finish"))
        }
    }

    let root = tempfile::tempdir()?;
    let mut store = ConversationStore::open(root.path())?;
    start(&mut store)?;
    append_chunk(&mut store, 1)?;
    append(&mut store, record(2, REQUEST_COMPLETE, json!({"bytes": 1})))?;
    for (fail_pass, expected) in [(1, b"".as_slice()), (2, b"x")] {
        let mut bytes = Vec::new();
        let mut calls = 0;
        let error = write_raw_exchange_content_with(
            root.path(),
            ID,
            RawDirection::Request,
            false,
            &mut bytes,
            |_, _, _, output| {
                calls += 1;
                if calls == fail_pass {
                    Ok(Box::new(FailOnFinish(output)))
                } else {
                    Ok(Box::new(output))
                }
            },
        )
        .unwrap_err();
        assert_eq!(error.root_cause().to_string(), "failed to finish");
        assert_eq!(calls, fail_pass);
        assert_eq!(bytes, expected);
    }
    Ok(())
}
