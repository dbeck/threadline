use anyhow::Result;
use serde_json::{Value, json};
use threadline_store::conversation::ParsedCapture;
use threadline_store::{ConversationStore, EventBlob, EventRecord};
use uuid::Uuid;

pub fn append(
    store: &mut ConversationStore,
    id: &str,
    sequence: u64,
    kind: &str,
    payload: Value,
    bytes: Option<&[u8]>,
) -> Result<()> {
    let Value::Object(payload) = payload else {
        panic!("expected object")
    };
    let exchange_id = Uuid::parse_str(id)?;
    let event = EventRecord {
        exchange_id,
        sequence,
        ts_us: -5 - (sequence / 2) as i64,
        type_name: kind,
        payload,
        blob: bytes.map(|bytes| EventBlob {
            role: "chunk",
            kind: "chunk",
            bytes,
        }),
    };
    store.apply(ParsedCapture::new(exchange_id, sequence), Some(event))?;
    Ok(())
}

pub fn start_with_encodings(
    store: &mut ConversationStore,
    id: &str,
    encodings: Value,
) -> Result<()> {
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
