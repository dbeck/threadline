use std::collections::HashMap;
use std::path::Path;

use anyhow::{Result, ensure};
use rusqlite::params;

use crate::reference::ReferenceTarget::Step;
use crate::step::validate_id;
use crate::{read_blob, schema};

#[derive(Debug, PartialEq, Eq)]
pub struct StepMatch {
    pub content_reference: String,
    pub turn_id: Option<String>,
    pub direction: String,
    /// The text around the first match, with invalid UTF-8 replaced.
    pub excerpt: String,
}

/// Find steps whose content contains the exact bytes of `text`, newest first.
/// Content that cannot be read and verified ends the search with an error.
pub fn search_steps(
    root: impl AsRef<Path>,
    text: &str,
    session_id: Option<&str>,
    limit: i64,
) -> Result<Vec<StepMatch>> {
    ensure!(!text.is_empty(), "search text must not be empty");
    ensure!(limit > 0, "search limit must be positive");
    let root = root.as_ref();
    let limit = usize::try_from(limit)?;
    let mut db = schema::open_read_only(&root.join("store.db"))?;
    let tx = db.transaction()?;
    let mut statement = tx.prepare(
        "SELECT step_id, turn_id, kind, direction, content_hash FROM step
         WHERE content_hash IS NOT NULL AND (?1 IS NULL OR session_id = ?1)
         ORDER BY ts_us DESC NULLS LAST, step_id ASC",
    )?;
    let mut rows = statement.query(params![session_id])?;
    let mut excerpts: HashMap<String, Option<String>> = HashMap::new();
    let mut matches = Vec::new();
    while matches.len() < limit
        && let Some(row) = rows.next()?
    {
        let hash: String = row.get("content_hash")?;
        if !excerpts.contains_key(&hash) {
            let content = read_blob(&tx, root, &hash)?;
            excerpts.insert(hash.clone(), excerpt(&content, text.as_bytes()));
        }
        let Some(excerpt) = &excerpts[&hash] else {
            continue;
        };
        let kind: String = row.get("kind")?;
        let step_id: String = row.get("step_id")?;
        Step.validate_fields(&kind, &step_id)?;
        let turn_id: Option<String> = row.get("turn_id")?;
        if let Some(turn_id) = &turn_id {
            validate_id(turn_id, "turn ID")?;
        }
        let direction: String = row.get("direction")?;
        ensure!(
            matches!(direction.as_str(), "request" | "response"),
            "invalid direction {direction:?} for step {step_id}"
        );
        matches.push(StepMatch {
            content_reference: Step.format_reference(&kind, &step_id, &hash)?,
            turn_id,
            direction,
            excerpt: excerpt.clone(),
        });
    }
    Ok(matches)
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
}
