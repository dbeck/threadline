use std::collections::BTreeMap;

use anyhow::{Result, ensure};
use rusqlite::{OptionalExtension, params};
use serde_json::{Map, Value};
use uuid::Uuid;

use crate::Store;

pub struct EventRecord<'a> {
    pub exchange_id: Uuid,
    pub sequence: u64,
    pub ts_us: i64,
    pub type_name: &'a str,
    pub payload: Map<String, Value>,
    pub blob: Option<EventBlob<'a>>,
}

pub struct EventBlob<'a> {
    pub role: &'a str,
    pub kind: &'a str,
    pub bytes: &'a [u8],
}

pub(crate) struct RawAppend<'a> {
    id: String,
    event: EventRecord<'a>,
    refs: BTreeMap<String, String>,
}

impl<'a> RawAppend<'a> {
    // Check the identity under the writer lock before publishing any new files.
    pub(crate) fn new(store: &Store, mut event: EventRecord<'a>) -> Result<Option<Self>> {
        super::validate_exchange_id(event.exchange_id)?;
        let exchange_id = event.exchange_id.to_string();
        let id = super::event_id(&exchange_id, event.sequence);
        event
            .payload
            .insert("sequence".into(), event.sequence.into());
        let mut refs = BTreeMap::new();
        if let Some(blob) = &event.blob {
            refs.insert(blob.role.to_owned(), crate::blobs::hash(blob.bytes));
        }
        let existing = store
            .db
            .query_row(
                "SELECT exchange_id, type, ts_us, payload, blobs FROM event WHERE event_id=?1",
                [&id],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, String>(4)?,
                    ))
                },
            )
            .optional()?;
        if let Some((exchange, kind, time, payload, blobs)) = existing {
            ensure!(
                exchange == exchange_id
                    && kind == event.type_name
                    && time == event.ts_us
                    && serde_json::from_str::<Map<String, Value>>(&payload)? == event.payload
                    && serde_json::from_str::<BTreeMap<String, String>>(&blobs)? == refs,
                "conflicting evidence for event {id}"
            );
            if let Some(blob) = &event.blob {
                store.get(&refs[blob.role])?;
            }
            return Ok(None);
        }
        Ok(Some(Self { id, event, refs }))
    }

    pub(crate) fn publish(&self, store: &Store) -> Result<Option<crate::PreparedBlob>> {
        let Some(input) = &self.event.blob else {
            return Ok(None);
        };
        let blob = store.prepare_blob(self.refs[input.role].clone(), input.bytes)?;
        Ok(Some(blob))
    }

    pub(crate) fn insert(
        &self,
        tx: &rusqlite::Transaction<'_>,
        prepared: Option<&crate::PreparedBlob>,
    ) -> Result<()> {
        if let (Some(blob), Some(input)) = (prepared, &self.event.blob)
            && !blob.indexed
        {
            blob.register(tx, input.kind)?;
        }
        tx.execute(
            "INSERT INTO event(event_id, exchange_id, type, ts_us, payload, blobs)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                self.id,
                self.event.exchange_id.to_string(),
                self.event.type_name,
                self.event.ts_us,
                serde_json::to_string(&self.event.payload)?,
                serde_json::to_string(&self.refs)?
            ],
        )?;
        Ok(())
    }
}
