use std::collections::BTreeMap;
use std::fs::File;
use std::path::Path;

use anyhow::{Result, ensure};
use rusqlite::{OptionalExtension, params};
use serde_json::{Map, Value};
use uuid::Uuid;

use crate::{Store, raw};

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

pub struct CaptureStore(Store);

impl CaptureStore {
    pub fn open(root: impl AsRef<Path>) -> Result<Self> {
        Ok(Self(Store::open_writer(
            root.as_ref(),
            crate::schema::Writer::Raw,
        )?))
    }

    pub fn append(&mut self, event: EventRecord<'_>) -> Result<()> {
        self.append_with_sync(event, sync_blob)
    }

    fn append_with_sync(
        &mut self,
        event: EventRecord<'_>,
        sync: fn(&Path, &Path) -> Result<()>,
    ) -> Result<()> {
        let Some(event) = RawAppend::new(&self.0, event)? else {
            return Ok(());
        };
        let blob = event.publish(&self.0, sync)?;
        let tx = self
            .0
            .db
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        event.insert(&tx, blob.as_ref())?;
        tx.commit()?;
        Ok(())
    }
}

pub(super) struct RawAppend<'a> {
    id: String,
    event: EventRecord<'a>,
    refs: BTreeMap<String, String>,
}

impl<'a> RawAppend<'a> {
    // Check the identity under the writer lock before publishing any new files.
    pub(super) fn new(store: &Store, mut event: EventRecord<'a>) -> Result<Option<Self>> {
        raw::validate_exchange_id(event.exchange_id)?;
        let exchange_id = event.exchange_id.to_string();
        let id = raw::event_id(&exchange_id, event.sequence);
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

    pub(super) fn publish(
        &self,
        store: &Store,
        sync: fn(&Path, &Path) -> Result<()>,
    ) -> Result<Option<crate::PreparedBlob>> {
        let Some(input) = &self.event.blob else {
            return Ok(None);
        };
        let blob = store.prepare_blob(self.refs[input.role].clone(), input.bytes)?;
        sync(&store.root.join("blobs").join(&blob.relative), &store.root)?;
        Ok(Some(blob))
    }

    pub(super) fn insert(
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

pub(super) fn sync_blob(path: &Path, root: &Path) -> Result<()> {
    // A published orphan may have survived a process crash before its directory was synced.
    for item in path.ancestors().take_while(|p| *p != root) {
        File::open(item)?.sync_all()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::Connection;
    use serde_json::json;

    fn chunk(seq: u64, bytes: &[u8]) -> EventRecord<'_> {
        EventRecord {
            exchange_id: Uuid::from_u128(0x01930000000070008000000000000001),
            sequence: seq,
            ts_us: if seq == 0 { 10 } else { 9 },
            type_name: "raw_request_chunk",
            payload: Map::from_iter([
                ("offset".into(), json!(seq * 3)),
                ("bytes".into(), json!(bytes.len())),
            ]),
            blob: Some(EventBlob {
                role: "chunk",
                kind: "chunk",
                bytes,
            }),
        }
    }

    fn count(db: &Connection, table: &str) -> Result<i64> {
        Ok(db.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))?)
    }

    #[test]
    fn event_identity_is_immutable_and_blob_registration_is_atomic() -> Result<()> {
        let root = tempfile::tempdir()?;
        let mut store = CaptureStore::open(root.path())?;
        let db = Connection::open(root.path().join("store.db"))?;
        let sync: i32 = store
            .0
            .db
            .pragma_query_value(None, "synchronous", |r| r.get(0))?;
        let mode: String = store
            .0
            .db
            .pragma_query_value(None, "journal_mode", |r| r.get(0))?;
        assert_eq!((mode.as_str(), sync), ("wal", 2));
        for seq in [0, 1, 2, 1] {
            store.append(chunk(seq, b"abc"))?;
        }
        assert_eq!((count(&db, "event")?, count(&db, "blob")?), (3, 1));
        assert!(store.append(chunk(1, b"ABC")).is_err());
        let mut changed = chunk(1, b"abc");
        changed.ts_us += 1;
        assert!(store.append(changed).is_err());
        let mut stmt = db.prepare(
            "SELECT event_id, ts_us, json_extract(payload,'$.sequence'), json_extract(blobs,'$.chunk')
             FROM event ORDER BY event_id",
        )?;
        let mut rows = stmt.query([])?;
        for seq in 0..3 {
            let row = rows.next()?.unwrap();
            assert_eq!(
                row.get::<_, String>(0)?,
                format!("01930000-0000-7000-8000-000000000001:{seq:020}")
            );
            assert_eq!(row.get::<_, i64>(1)?, if seq == 0 { 10 } else { 9 });
            assert_eq!(row.get::<_, i64>(2)?, seq);
            assert_eq!(store.0.get(&row.get::<_, String>(3)?)?, b"abc");
        }
        drop(rows);
        drop(stmt);
        db.execute_batch(
            "CREATE TRIGGER stop BEFORE INSERT ON event BEGIN SELECT RAISE(ABORT,'stopped'); END",
        )?;
        assert!(store.append(chunk(3, b"xyz")).is_err());
        assert_eq!((count(&db, "event")?, count(&db, "blob")?), (3, 1));
        db.execute_batch("DROP TRIGGER stop")?;
        let digest = crate::blobs::hash(b"xyz");
        let path = root
            .path()
            .join("blobs")
            .join(crate::blobs::relative_path(&digest)?);
        assert_eq!(std::fs::read(&path)?, b"xyz");
        std::fs::write(&path, b"bad")?;
        assert!(store.append(chunk(3, b"xyz")).is_err());
        std::fs::write(&path, b"xyz")?;
        store.append(chunk(3, b"xyz"))?;
        assert_eq!(store.0.get(&digest)?, b"xyz");
        db.execute("DELETE FROM blob WHERE hash=?1", [&digest])?;
        assert!(store.append(chunk(3, b"xyz")).is_err());
        assert_eq!(count(&db, "blob")?, 1);
        Ok(())
    }

    #[test]
    fn rejects_other_exchange_ids_before_publishing_bytes() -> Result<()> {
        let root = tempfile::tempdir()?;
        let mut store = CaptureStore::open(root.path())?;
        for id in [
            "01930000-0000-4000-8000-000000000001",
            "01930000-0000-7000-0000-000000000001",
        ] {
            let mut record = chunk(0, b"abc");
            record.exchange_id = Uuid::parse_str(id)?;
            let error = store.append(record).unwrap_err();
            assert!(error.to_string().contains("UUIDv7"));
        }
        assert_eq!(count(&store.0.db, "event")?, 0);
        assert_eq!(count(&store.0.db, "blob")?, 0);
        assert!(
            std::fs::read_dir(root.path().join("blobs"))?
                .next()
                .is_none()
        );
        Ok(())
    }

    #[test]
    fn a_failed_file_sync_cannot_publish_an_event() -> Result<()> {
        let root = tempfile::tempdir()?;
        let mut store = CaptureStore::open(root.path())?;
        assert!(
            store
                .append_with_sync(chunk(0, b"abc"), |_, _| anyhow::bail!("sync failed"))
                .is_err()
        );
        assert_eq!(
            (count(&store.0.db, "blob")?, count(&store.0.db, "event")?),
            (0, 0)
        );
        drop(store);
        CaptureStore::open(root.path())?.append(chunk(0, b"abc"))?;
        Ok(())
    }

    #[test]
    fn restart_refuses_conversation_rows_and_preserves_evidence() -> Result<()> {
        for insert in [
            "INSERT INTO turn(turn_id, session_id, seq, kind, status, started_ts_us)
             VALUES ('t', 's', 0, 'work', 'open', 1)",
            "INSERT INTO step(step_id, session_id, kind, direction, provenance)
             VALUES ('p', 's', 'message', 'request', 'test')",
            "INSERT INTO section(section_id, step_id, position, kind) VALUES ('s', 'p', 0, 'text')",
            "INSERT INTO context_entry(context_entry_id, step_id, position, kind, target_id, content_hash, provenance)
             VALUES ('e', 'p', 0, 'text', 'target', 'hash', 'test')",
        ] {
            let root = tempfile::tempdir()?;
            CaptureStore::open(root.path())?.append(chunk(0, b"abc"))?;
            let db = Connection::open(root.path().join("store.db"))?;
            db.execute(insert, [])?;
            // On this connection, data_version changes when another connection commits.
            let data_version = || db.query_row("PRAGMA data_version", [], |r| r.get::<_, i64>(0));
            let before = data_version()?;
            let lock = root.path().join("writer.lock");
            std::fs::remove_file(&lock)?;

            let error = CaptureStore::open(root.path()).err().expect("mixed store reopened");
            assert!(error.to_string().contains("conversation rows"), "{insert}: {error}");
            assert_eq!(data_version()?, before);
            assert!(!lock.exists());
            let report = crate::verify(root.path())?;
            assert_eq!(report.checked, 1);
            assert!(report.problems.is_empty(), "{:?}", report.problems);
        }
        Ok(())
    }

    #[test]
    fn capture_checks_the_destination_before_writing() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path().join("legacy");
        drop(Store::open(&root)?);
        let lock = root.join("writer.lock");
        std::fs::remove_file(&lock)?;
        assert!(CaptureStore::open(&root).is_err());
        assert!(!lock.exists());
        let unrelated = tmp.path().join("unrelated");
        std::fs::create_dir(&unrelated)?;
        std::fs::write(unrelated.join("user-file"), b"content")?;
        assert!(CaptureStore::open(&unrelated).is_err());
        assert!(!unrelated.join("writer.lock").exists());
        let lock_only = tempfile::tempdir_in(tmp.path())?;
        let path = lock_only.path().join("writer.lock");
        std::fs::write(&path, b"unrelated")?;
        assert!(CaptureStore::open(lock_only.path()).is_err());
        assert_eq!(std::fs::read(&path)?, b"unrelated");
        for sql in [
            "UPDATE meta SET value='other' WHERE key='capture_format'",
            "UPDATE meta SET value='11' WHERE key='schema_version'",
            "CREATE TABLE session(id TEXT)",
            "ALTER TABLE step DROP COLUMN parent_id",
            "DROP INDEX event_by_type",
            "DROP INDEX event_by_exchange; CREATE INDEX event_by_exchange ON event(ts_us,exchange_id)",
            "ALTER TABLE event RENAME COLUMN payload TO bytes",
            "DROP TABLE event; CREATE TABLE event(event_id TEXT,exchange_id TEXT NOT NULL,type TEXT NOT NULL,ts_us INTEGER NOT NULL,payload TEXT NOT NULL,blobs TEXT NOT NULL); CREATE INDEX event_by_type ON event(type,ts_us); CREATE INDEX event_by_exchange ON event(exchange_id,ts_us)",
        ] {
            let root = tempfile::tempdir_in(tmp.path())?;
            let store = CaptureStore::open(root.path())?;
            assert!(CaptureStore::open(root.path()).is_err());
            drop(store);
            let db = Connection::open(root.path().join("store.db"))?;
            db.execute_batch(sql)?;
            let before = db.query_row("PRAGMA schema_version", [], |r| r.get::<_, i64>(0))?;
            std::fs::remove_file(root.path().join("writer.lock"))?;
            assert!(CaptureStore::open(root.path()).is_err(), "{sql}");
            assert!(!root.path().join("writer.lock").exists());
            assert_eq!(
                db.query_row("PRAGMA schema_version", [], |r| r.get::<_, i64>(0))?,
                before
            );
        }
        Ok(())
    }
}
