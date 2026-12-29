use super::*;

fn append(store: &mut ConversationStore, event: EventRecord<'_>) -> Result<()> {
    let source = ParsedCapture::new(event.exchange_id, event.sequence);
    store.apply(source, Some(event))?;
    Ok(())
}

// A failed writer refuses further input, so each rejected append needs its own.
fn rejects(root: &Path, event: EventRecord<'_>) -> Result<()> {
    assert!(append(&mut ConversationStore::open(root)?, event).is_err());
    Ok(())
}

#[test]
fn event_identity_is_immutable_and_blob_registration_is_atomic() -> Result<()> {
    let tmp = tempdir()?;
    let root = tmp.path();
    let event = |seq: u64, bytes| {
        let mut event = chunk(seq, seq as usize * 3, bytes);
        event.ts_us = if seq == 0 { 10 } else { 9 };
        event
    };
    let mut store = ConversationStore::open(root)?;
    let settings = &store.store.db;
    let sync: i32 = settings.pragma_query_value(None, "synchronous", |r| r.get(0))?;
    let mode: String = settings.pragma_query_value(None, "journal_mode", |r| r.get(0))?;
    assert_eq!((mode.as_str(), sync), ("wal", 2));
    for seq in [0, 1, 2, 1] {
        append(&mut store, event(seq, b"abc"))?;
    }
    drop(store);
    let db = Connection::open(root.join("store.db"))?;
    let counts = || (count(&db, "event"), count(&db, "blob"));
    assert_eq!(counts(), (3, 1));
    rejects(root, event(1, b"ABC"))?;
    let mut changed = event(1, b"abc");
    changed.ts_us += 1;
    rejects(root, changed)?;

    let mut query = db.prepare(
        "SELECT event_id, ts_us, payload ->> 'sequence', blobs ->> 'chunk'
         FROM event ORDER BY event_id",
    )?;
    let rows: Vec<(String, i64, i64, String)> = query
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
        .collect::<rusqlite::Result<_>>()?;
    let expected = [(0, 10), (1, 9), (2, 9)]
        .map(|(seq, ts_us)| (format!("{ID}:{seq:020}"), ts_us, seq, blobs::hash(b"abc")));
    assert_eq!(rows, expected);
    assert_eq!(Store::open(root)?.get(&rows[0].3)?, b"abc");

    let mut store = ConversationStore::open(root)?;
    db.execute_batch(
        "CREATE TRIGGER stop BEFORE INSERT ON event BEGIN SELECT RAISE(ABORT,'stopped'); END",
    )?;
    assert!(append(&mut store, event(3, b"xyz")).is_err());
    drop(store);
    assert_eq!(counts(), (3, 1));
    db.execute_batch("DROP TRIGGER stop")?;
    let digest = blobs::hash(b"xyz");
    let path = root.join("blobs").join(blobs::relative_path(&digest)?);
    assert_eq!(std::fs::read(&path)?, b"xyz");
    std::fs::write(&path, b"bad")?;
    rejects(root, event(3, b"xyz"))?;
    std::fs::write(&path, b"xyz")?;
    append(&mut ConversationStore::open(root)?, event(3, b"xyz"))?;
    assert_eq!(Store::open(root)?.get(&digest)?, b"xyz");
    db.execute("DELETE FROM blob WHERE hash=?1", [&digest])?;
    rejects(root, event(3, b"xyz"))?;
    assert_eq!(counts(), (4, 1));
    Ok(())
}

#[test]
fn rejects_other_exchange_ids_before_publishing_bytes() -> Result<()> {
    let tmp = tempdir()?;
    for id in [
        "01930000-0000-4000-8000-000000000001",
        "01930000-0000-7000-0000-000000000001",
    ] {
        let mut store = ConversationStore::open(tmp.path())?;
        let mut event = chunk(0, 0, b"abc");
        event.exchange_id = Uuid::parse_str(id)?;
        let error = append(&mut store, event).unwrap_err();
        assert!(error.to_string().contains("UUIDv7"));
        assert_eq!(count(&store.store.db, "event"), 0);
        assert_eq!(count(&store.store.db, "blob"), 0);
    }
    assert!(
        std::fs::read_dir(tmp.path().join("blobs"))?
            .next()
            .is_none()
    );
    Ok(())
}

#[test]
fn a_failed_file_sync_commits_nothing_and_a_retry_checks_the_file() -> Result<()> {
    for (raw, published) in [(true, b"raw".as_slice()), (false, b"guide")] {
        let tmp = tempdir()?;
        let root = tmp.path();
        let apply = |store: &mut ConversationStore| {
            let mut capture = request();
            capture.inputs.insert(0, started());
            store.apply(capture, raw.then(|| chunk(3, 0, b"raw")))
        };
        let mut store = ConversationStore::open(root)?;
        // Fail only for the blob under test, so each publication path is reached.
        store.store.sync_blob = if raw {
            |path, root| {
                ensure!(!path.ends_with(blobs::hash(b"raw")), "sync failed");
                blobs::sync(path, root)
            }
        } else {
            |path, root| {
                ensure!(!path.ends_with(blobs::hash(b"guide")), "sync failed");
                blobs::sync(path, root)
            }
        };
        let error = apply(&mut store).unwrap_err();
        assert_eq!(error.to_string(), "sync failed");
        for table in ["blob", "event", "parsed_change", "session", "turn", "step"] {
            assert_eq!(count(&store.store.db, table), 0, "{table}");
        }
        drop(store);

        let path = blobs::relative_path(&blobs::hash(published))?;
        let path = root.join("blobs").join(path);
        assert_eq!(std::fs::read(&path)?, published);
        std::fs::write(&path, b"damaged")?;
        assert!(apply(&mut ConversationStore::open(root)?).is_err());
        std::fs::write(&path, published)?;
        let mut store = ConversationStore::open(root)?;
        assert_eq!(apply(&mut store)?.0, Some(1));
        assert_eq!(count(&store.store.db, "event"), i64::from(raw));
        assert!(crate::verify(root)?.problems.is_empty());
    }
    Ok(())
}

#[test]
fn a_blob_is_registered_only_after_its_file_is_synced() -> Result<()> {
    let tmp = tempdir()?;
    let root = tmp.path();
    let path = blobs::relative_path(&blobs::hash(b"hello"))?;
    let path = root.join("blobs").join(path);
    // The first attempt publishes a new file. The second adopts it.
    for _ in 0..2 {
        let mut store = Store::open(root)?;
        store.sync_blob = |_, _| anyhow::bail!("sync failed");
        let error = store.put("text", b"hello").unwrap_err();
        assert_eq!(error.to_string(), "sync failed");
        assert_eq!(count(&store.db, "blob"), 0);
        assert_eq!(std::fs::read(&path)?, b"hello");
    }
    let store = Store::open(root)?;
    std::fs::write(&path, b"HELLO")?;
    assert!(store.put("text", b"hello").is_err());
    assert_eq!(count(&store.db, "blob"), 0);
    std::fs::write(&path, b"hello")?;
    let hash = store.put("text", b"hello")?;
    assert_eq!(store.get(&hash)?, b"hello");
    Ok(())
}
