use std::collections::BTreeMap;
use std::fs;

use anyhow::Result;
use rusqlite::{Connection, types::Value as Cell};
use tempfile::{TempDir, tempdir};

type Table = Vec<Vec<Cell>>;
type Model = BTreeMap<&'static str, Table>;

pub fn snapshot(db: &Connection) -> Result<Model> {
    ["session", "turn", "step", "section", "context_entry"]
        .into_iter()
        .map(|table| {
            let mut stmt = db.prepare(&format!("SELECT * FROM {table} ORDER BY rowid"))?;
            Ok((table, rows(&mut stmt)?))
        })
        .collect()
}

fn rows(stmt: &mut rusqlite::Statement<'_>) -> Result<Table> {
    let columns = stmt.column_count();
    let rows = stmt.query_map([], |row| {
        (0..columns)
            .map(|i| row.get(i))
            .collect::<rusqlite::Result<Vec<_>>>()
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

// Parallel clients can arrive in either order. Match their sessions by opening
// prompt and keep a single identity map, including forward references.
pub fn normalized(db: &Connection) -> Result<Model> {
    let mut ids = BTreeMap::new();
    let mut tables = Model::new();
    let by_step = "LEFT JOIN step s USING(step_id) LEFT JOIN turn t USING(turn_id)";
    for (table, joins, session, order) in [
        ("session", "", "m", "m.rowid"),
        ("turn", "", "m", "m.seq"),
        (
            "step",
            "LEFT JOIN turn t USING(turn_id)",
            "m",
            "t.seq, m.seq",
        ),
        ("section", by_step, "s", "t.seq, s.seq, m.position"),
        ("context_entry", by_step, "s", "t.seq, s.seq, m.position"),
    ] {
        let mut stmt = db.prepare(&format!(
            "SELECT m.* FROM {table} m {joins}
             LEFT JOIN session z ON z.session_id={session}.session_id
             ORDER BY (SELECT content_hash FROM step WHERE session_id=z.session_id
                       AND kind='UserMessage' ORDER BY rowid LIMIT 1), z.rowid, {order}, m.rowid"
        ))?;
        let mut values = rows(&mut stmt)?;
        for row in &mut values {
            for (name, cell) in stmt.column_names().zip(row) {
                match (name, cell) {
                    (
                        "session_id" | "turn_id" | "step_id" | "parent_id" | "section_id"
                        | "context_entry_id" | "target_id" | "exchange_id",
                        Cell::Text(id),
                    ) => {
                        let ordinal = ids.len();
                        *id = ids
                            .entry(id.clone())
                            .or_insert_with(|| format!("id{ordinal}"))
                            .clone();
                    }
                    (
                        "started_ts_us" | "last_ts_us" | "ended_ts_us" | "ts_us",
                        Cell::Integer(time),
                    ) => *time = 0,
                    _ => {}
                }
            }
        }
        tables.insert(table, values);
    }
    Ok(tables)
}

pub fn parsed_hashes(db: &Connection) -> Result<Vec<String>> {
    let mut stmt = db.prepare(
        "SELECT DISTINCT b.hash FROM parsed_change c, json_tree(c.inputs_json) j
        JOIN blob b ON b.hash=j.atom ORDER BY b.hash",
    )?;
    Ok(stmt
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

pub fn stripped_copy(dir: &TempDir, db: &Connection) -> Result<TempDir> {
    let copy = tempdir()?;
    let target = copy.path().join("store.db");
    db.execute("VACUUM INTO ?1", [target.to_str().unwrap()])?;
    let stripped = Connection::open(target)?;
    let hashes = parsed_hashes(&stripped)?;
    let mut stmt = db.prepare("SELECT hash,path FROM blob")?;
    let mut removed = 0;
    let mut shared = 0;
    for blob in stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
        let (hash, path) = blob?;
        let raw: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM event WHERE json_extract(blobs,'$.chunk')=?1)",
            [&hash],
            |r| r.get(0),
        )?;
        if raw && !hashes.contains(&hash) {
            stripped.execute("DELETE FROM blob WHERE hash=?1", [&hash])?;
            removed += 1;
        } else {
            if raw {
                shared += 1;
                assert_eq!(fs::read(dir.path().join("blobs").join(&path))?, b"done");
            }
            let out = copy.path().join("blobs").join(&path);
            fs::create_dir_all(out.parent().unwrap())?;
            fs::copy(dir.path().join("blobs").join(path), out)?;
        }
    }
    assert_eq!(shared, 1);
    assert!(removed > 0);
    stripped.execute("DELETE FROM event", [])?;
    assert_eq!(
        stripped.query_row("SELECT count(*) FROM event", [], |r| r.get::<_, i64>(0))?,
        0
    );
    assert_eq!(parsed_hashes(&stripped)?, hashes);
    Ok(copy)
}
