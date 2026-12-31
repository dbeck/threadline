use std::path::Path;

use anyhow::{Context, Result, ensure};
use rusqlite::{Row, Transaction};

use super::{TurnSummary, turn_summary};
use crate::context::{context_entries, find_opening_context};
use crate::reference::ReferenceTarget::Step;
use crate::section::step_sections;
use crate::step::{validate_direction, validate_id};
use crate::usage::{Responses, UsageTotals, read_usage};
use crate::{read_blob, schema};

/// A turn with the verified content of its steps.
#[derive(Debug)]
pub struct TurnDetails {
    pub turn: TurnSummary,
    pub end_reason: Option<String>,
    pub started_ts_us: i64,
    pub ended_ts_us: Option<i64>,
    /// Earlier steps listed by the opening context, or `None` without one.
    pub recalled_steps: Option<usize>,
    pub groups: Vec<StepGroup>,
    pub usage: UsageTotals,
}

/// Consecutive steps of one request or one response.
#[derive(Debug)]
pub struct StepGroup {
    pub source: StepSource,
    pub steps: Vec<StepContent>,
}

#[derive(Debug)]
pub enum StepSource {
    Request {
        user_agent: Option<String>,
        retry_count: Option<i64>,
        requested_model: Option<String>,
    },
    Response {
        response_id: Option<String>,
        served_model: Option<String>,
        finish_reason: Option<String>,
        usage: UsageTotals,
    },
}

#[derive(Debug)]
pub struct StepContent {
    pub seq: Option<i64>,
    pub kind: String,
    pub content: Option<Vec<u8>>,
    pub sections: Vec<SectionContent>,
}

#[derive(Debug)]
pub struct SectionContent {
    pub kind: String,
    pub content: Option<Vec<u8>>,
}

/// Read a turn and all its content. Content that cannot be verified is an error.
pub fn turn_details(root: impl AsRef<Path>, turn_id: &str) -> Result<TurnDetails> {
    validate_id(turn_id, "turn ID")?;
    let root = root.as_ref();
    let mut db = schema::open_read_only(&root.join("store.db"))?;
    let tx = db.transaction()?;
    let mut statement = tx.prepare(
        "SELECT turn_id, session_id, seq, kind, status, end_reason, started_ts_us, ended_ts_us
         FROM turn WHERE turn_id = ?1",
    )?;
    let mut rows = statement.query([turn_id])?;
    let row = rows
        .next()?
        .with_context(|| format!("no recorded turn matches {turn_id}"))?;
    let recalled_steps = find_opening_context(&tx, turn_id)?
        .map(|id| context_entries(&tx, &id, None, None))
        .transpose()?
        .map(|entries| entries.len());
    Ok(TurnDetails {
        turn: turn_summary(row)?,
        end_reason: row.get("end_reason")?,
        started_ts_us: row.get("started_ts_us")?,
        ended_ts_us: row.get("ended_ts_us")?,
        recalled_steps,
        groups: step_groups(&tx, root, turn_id)?,
        usage: read_usage(&tx, &Responses::Turn(turn_id))?,
    })
}

fn step_groups(tx: &Transaction<'_>, root: &Path, turn_id: &str) -> Result<Vec<StepGroup>> {
    let mut statement = tx.prepare(
        "SELECT step_id, seq, kind, direction, content_hash, bytes, exchange_id, user_agent, retry_count,
                requested_model, response_id, served_model, finish_reason
         FROM step WHERE turn_id = ?1 ORDER BY seq ASC NULLS LAST, step_id ASC",
    )?;
    let mut rows = statement.query([turn_id])?;
    let mut groups: Vec<StepGroup> = Vec::new();
    let mut current = None;
    while let Some(row) = rows.next()? {
        let exchange: (String, String) = (row.get("exchange_id")?, row.get("direction")?);
        validate_direction(&exchange.1, &row.get::<_, String>("step_id")?)?;
        if current.as_ref() != Some(&exchange) {
            groups.push(StepGroup {
                source: step_source(tx, row, &exchange)?,
                steps: Vec::new(),
            });
            current = Some(exchange);
        }
        let step = step_content(tx, root, row)?;
        groups.last_mut().unwrap().steps.push(step);
    }
    Ok(groups)
}

fn step_source(
    tx: &Transaction<'_>,
    row: &Row<'_>,
    (exchange_id, direction): &(String, String),
) -> Result<StepSource> {
    Ok(if direction == "response" {
        StepSource::Response {
            response_id: row.get("response_id")?,
            served_model: row.get("served_model")?,
            finish_reason: row.get("finish_reason")?,
            usage: read_usage(tx, &Responses::Exchange(exchange_id))?,
        }
    } else {
        StepSource::Request {
            user_agent: row.get("user_agent")?,
            retry_count: row.get("retry_count")?,
            requested_model: row.get("requested_model")?,
        }
    })
}

fn step_content(tx: &Transaction<'_>, root: &Path, row: &Row<'_>) -> Result<StepContent> {
    let step_id: String = row.get("step_id")?;
    let kind: String = row.get("kind")?;
    Step.validate_fields(&kind, &step_id)?;
    let hash: Option<String> = row.get("content_hash")?;
    let content = read_content(tx, root, hash.as_deref(), row.get("bytes")?)
        .with_context(|| format!("step {step_id}"))?;
    let sections = step_sections(tx, &step_id)?
        .into_iter()
        .map(|section| {
            let hash = section.content_hash.as_deref();
            Ok(SectionContent {
                content: read_content(tx, root, hash, section.bytes)
                    .with_context(|| format!("section {}", section.section_id))?,
                kind: section.kind,
            })
        })
        .collect::<Result<_>>()?;
    Ok(StepContent {
        seq: row.get("seq")?,
        kind,
        content,
        sections,
    })
}

/// Read verified content and check it against the size recorded beside its hash.
fn read_content(
    tx: &Transaction<'_>,
    root: &Path,
    hash: Option<&str>,
    bytes: Option<i64>,
) -> Result<Option<Vec<u8>>> {
    let Some(hash) = hash else {
        ensure!(bytes.is_none(), "size without content");
        return Ok(None);
    };
    let content = read_blob(tx, root, hash)?;
    if let Some(bytes) = bytes {
        ensure!(
            i64::try_from(content.len())? == bytes,
            "size mismatch for content {hash}"
        );
    }
    Ok(Some(content))
}
