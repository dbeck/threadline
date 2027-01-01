use std::collections::HashMap;
use std::fmt;
use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use rusqlite::{Transaction, params};

use crate::reference::ReferenceTarget::{self, Section, Step};
use crate::step::{validate_direction, validate_id};
use crate::{read_blob, schema};

#[derive(Debug, PartialEq, Eq)]
pub struct StepMatch {
    pub content_reference: String,
    pub turn_id: Option<String>,
    pub direction: String,
    /// The text around the first match, with invalid UTF-8 replaced.
    pub excerpt: String,
}

/// A step or section whose content contains the text.
#[derive(Debug)]
pub struct SearchMatch {
    pub target: ReferenceTarget,
    pub id: String,
    pub kind: String,
    pub hash: String,
    pub turn_id: Option<String>,
    pub direction: String,
    pub provenance: String,
    pub ts_us: Option<i64>,
    /// The text around the first match, with invalid UTF-8 replaced.
    pub excerpt: String,
}

/// The last item that a search examined, where the next page continues.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SearchCursor {
    ts_us: Option<i64>,
    target: ReferenceTarget,
    id: String,
}

impl SearchCursor {
    /// Read a cursor that was written with `Display`.
    pub fn parse(text: &str) -> Option<Self> {
        let (ts, rest) = text.split_once('|')?;
        let (target, id) = rest.split_once('|')?;
        Some(Self {
            ts_us: match ts {
                "" => None,
                ts => Some(ts.parse().ok()?),
            },
            target: target_named(target)?,
            id: id.to_owned(),
        })
    }
}

impl fmt::Display for SearchCursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(ts_us) = self.ts_us {
            write!(f, "{ts_us}")?;
        }
        write!(f, "|{}|{}", self.target.name(), self.id)
    }
}

fn target_named(name: &str) -> Option<ReferenceTarget> {
    [Step, Section]
        .into_iter()
        .find(|target| target.name() == name)
}

/// What to search. An empty kind or direction matches everything.
pub(crate) struct Search<'a> {
    pub text: &'a str,
    pub session_id: Option<&'a str>,
    pub kind: &'a str,
    pub direction: &'a str,
    pub sections: bool,
    pub after: Option<&'a SearchCursor>,
    pub limit: usize,
    pub time: Option<Duration>,
}

/// Find steps whose content contains the exact bytes of `text`, newest first.
/// Content that cannot be read and verified ends the search with an error.
pub fn search_steps(
    root: impl AsRef<Path>,
    text: &str,
    session_id: Option<&str>,
    limit: i64,
) -> Result<Vec<StepMatch>> {
    ensure!(limit > 0, "search limit must be positive");
    let root = root.as_ref();
    let mut db = schema::open_read_only(&root.join("store.db"))?;
    let tx = db.transaction()?;
    let query = Search {
        text,
        session_id,
        kind: "",
        direction: "",
        sections: false,
        after: None,
        limit: usize::try_from(limit)?,
        time: None,
    };
    let (matches, _) = search(&tx, root, &query)?;
    matches
        .into_iter()
        .map(|found| {
            Ok(StepMatch {
                content_reference: Step.format_reference(&found.kind, &found.id, &found.hash)?,
                turn_id: found.turn_id,
                direction: found.direction,
                excerpt: found.excerpt,
            })
        })
        .collect()
}

/// Returns the matches, newest first, and the last examined item if the search
/// stopped at its limit or time. Every search examines at least one item.
pub(crate) fn search(
    tx: &Transaction<'_>,
    root: &Path,
    query: &Search<'_>,
) -> Result<(Vec<SearchMatch>, Option<SearchCursor>)> {
    ensure!(!query.text.is_empty(), "search text must not be empty");
    let mut statement = tx.prepare(
        "SELECT * FROM (
             SELECT 'step' AS target, step_id AS id, kind, content_hash, turn_id, session_id,
                    direction, provenance, ts_us
             FROM step
             UNION ALL
             SELECT 'section', section_id, section.kind, section.content_hash, turn_id,
                    session_id, direction, provenance, ts_us
             FROM section JOIN step USING (step_id) WHERE ?4
         )
         WHERE content_hash IS NOT NULL AND (?1 IS NULL OR session_id = ?1)
           AND ?2 IN ('', kind) AND ?3 IN ('', direction)
           AND (?5 IS NULL
                OR (ts_us IS ?6 AND (target, id) > (?5, ?7))
                OR (?6 IS NOT NULL AND (ts_us < ?6 OR ts_us IS NULL)))
         ORDER BY ts_us DESC NULLS LAST, target, id",
    )?;
    let mut rows = statement.query(params![
        query.session_id,
        query.kind,
        query.direction,
        query.sections,
        query.after.map(|after| after.target.name()),
        query.after.and_then(|after| after.ts_us),
        query.after.map(|after| &after.id),
    ])?;
    let started = Instant::now();
    let mut excerpts: HashMap<String, Option<String>> = HashMap::new();
    let mut matches = Vec::new();
    let mut examined = None;
    while let Some(row) = rows.next()? {
        let out_of_time = query.time.is_some_and(|time| started.elapsed() > time);
        if examined.is_some() && (matches.len() >= query.limit || out_of_time) {
            return Ok((matches, examined));
        }
        let name: String = row.get("target")?;
        let target = target_named(&name).context("unknown search target")?;
        let id: String = row.get("id")?;
        let ts_us: Option<i64> = row.get("ts_us")?;
        examined = Some(SearchCursor {
            ts_us,
            target,
            id: id.clone(),
        });
        let hash: String = row.get("content_hash")?;
        if !excerpts.contains_key(&hash) {
            let content = read_blob(tx, root, &hash)?;
            excerpts.insert(hash.clone(), excerpt(&content, query.text.as_bytes()));
        }
        let Some(excerpt) = &excerpts[&hash] else {
            continue;
        };
        let kind: String = row.get("kind")?;
        target.validate_fields(&kind, &id)?;
        let turn_id: Option<String> = row.get("turn_id")?;
        if let Some(turn_id) = &turn_id {
            validate_id(turn_id, "turn ID")?;
        }
        let direction: String = row.get("direction")?;
        validate_direction(&direction, &id)?;
        matches.push(SearchMatch {
            target,
            id,
            kind,
            hash,
            turn_id,
            direction,
            provenance: row.get("provenance")?,
            ts_us,
            excerpt: excerpt.clone(),
        });
    }
    Ok((matches, None))
}

fn excerpt(content: &[u8], text: &[u8]) -> Option<String> {
    let at = content
        .windows(text.len())
        .position(|window| window == text)?;
    let start = character_start(content, at.saturating_sub(100));
    let end = character_start(content, (at + text.len() + 160).min(content.len()));
    Some(format!(
        "{}{}{}",
        if start > 0 { "…" } else { "" },
        String::from_utf8_lossy(&content[start..end]),
        if end < content.len() { "…" } else { "" }
    ))
}

/// Move back to the start of a UTF-8 character, which has at most three
/// continuation bytes.
fn character_start(content: &[u8], at: usize) -> usize {
    (at.saturating_sub(3)..=at)
        .rev()
        .find(|&index| {
            content
                .get(index)
                .is_none_or(|byte| byte & 0b1100_0000 != 0b1000_0000)
        })
        .unwrap_or(at)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn excerpts_keep_whole_characters_and_the_match() {
        for padding in ["é", "€", "😀"] {
            for shift in 0..4 {
                let before = padding.repeat(100);
                let after = format!("{}{}", "x".repeat(shift), padding.repeat(100));
                let content = format!("{before}{}needle{after}", "y".repeat(shift));
                let excerpt = excerpt(content.as_bytes(), b"needle").unwrap();
                assert!(!excerpt.contains('\u{fffd}'), "{excerpt}");
                assert!(excerpt.starts_with('…') && excerpt.ends_with('…'));
                let inner = excerpt.trim_matches('…');
                assert!(content.contains(inner) && inner.contains("needle"));
                let (left, right) = inner.split_once("needle").unwrap();
                assert!((100..=103).contains(&left.len()), "{}", left.len());
                assert!((157..=160).contains(&right.len()), "{}", right.len());
            }
        }
    }

    #[test]
    fn a_short_content_is_its_own_excerpt() {
        assert_eq!(excerpt(b"a needle", b"needle").unwrap(), "a needle");
        assert_eq!(excerpt(b"needle", b"a longer needle"), None);
    }

    #[test]
    fn a_search_out_of_time_continues_with_the_next_item() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let store = crate::Store::open(dir.path())?;
        for (id, ts, text) in [
            ("a", Some(2), "other"),
            ("b", Some(2), "needle"),
            ("c", Some(i64::MIN), "other"),
            ("d", None, "needle"),
            ("e", None, "needle"),
        ] {
            let hash = store.put("text", text.as_bytes())?;
            store.db.execute(
                "INSERT INTO step(step_id, session_id, kind, direction, provenance,
                                  content_hash, ts_us, exchange_id)
                 VALUES (?1, 's', 'Prose', 'response', 'observed', ?2, ?3, 'x')",
                params![id, hash, ts],
            )?;
        }
        let mut reader = schema::open_read_only(&dir.path().join("store.db"))?;
        let tx = reader.transaction()?;
        let mut after: Option<SearchCursor> = None;
        let mut pages: Vec<Vec<String>> = Vec::new();
        loop {
            let query = Search {
                text: "needle",
                session_id: None,
                kind: "",
                direction: "",
                sections: true,
                after: after.as_ref(),
                limit: 50,
                time: Some(Duration::ZERO),
            };
            let (matches, next) = search(&tx, dir.path(), &query)?;
            pages.push(matches.iter().map(|found| found.id.clone()).collect());
            assert!(pages.len() <= 5, "an item is examined again");
            match next {
                Some(next) => after = Some(SearchCursor::parse(&next.to_string()).unwrap()),
                None => break,
            }
        }
        let expected: [&[&str]; 5] = [&[], &["b"], &[], &["d"], &["e"]];
        assert_eq!(pages, expected.map(<[_]>::to_vec));
        Ok(())
    }
}
