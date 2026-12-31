use std::path::Path;

use anyhow::{Context, Result};
use rusqlite::{OptionalExtension, Transaction, params};

use crate::schema;

/// Tokens reported by a set of responses. A count that no response reported is `None`.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct UsageTotals {
    pub responses: i64,
    pub responses_without_usage: i64,
    pub prompt_tokens: Option<i64>,
    pub completion_tokens: Option<i64>,
    pub total_tokens: Option<i64>,
    pub reasoning_tokens: Option<i64>,
    pub cached_tokens: Option<i64>,
    pub cache_write_tokens: Option<i64>,
    /// The most used model comes first.
    pub models: Vec<ModelResponseCount>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct ModelResponseCount {
    pub served_model: Option<String>,
    pub responses: i64,
}

// Every step of a response repeats its usage. An exchange has one response.
const RESPONSES: &str = "WITH response AS (
    SELECT max(ts_us) AS ended_ts_us, max(nullif(served_model, '')) AS served_model,
           max(prompt_tokens) AS prompt, max(completion_tokens) AS completion,
           max(total_tokens) AS total, max(reasoning_tokens) AS reasoning,
           max(cached_tokens) AS cached,
           coalesce(max(cache_write_tokens),
                    max(cache_write_5m_tokens) + max(cache_write_1h_tokens),
                    max(cache_write_5m_tokens), max(cache_write_1h_tokens)) AS cache_write
    FROM step WHERE direction = 'response' AND (?1 IS NULL OR session_id = ?1)
    GROUP BY exchange_id
    HAVING ?2 IS NULL OR (ended_ts_us >= ?2 AND ended_ts_us < ?3))";

/// Add up the responses that ended on a UTC day, given as `YYYY-MM-DD`.
pub fn day_usage(root: impl AsRef<Path>, day: &str) -> Result<UsageTotals> {
    let mut db = schema::open_read_only(&root.as_ref().join("store.db"))?;
    let tx = db.transaction()?;
    let bounds = tx
        .query_row(
            "SELECT unixepoch(?1) * 1000000, (unixepoch(?1) + 86400) * 1000000
             WHERE date(?1) IS ?1",
            [day],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?
        .with_context(|| format!("{day:?} is not a date in the form YYYY-MM-DD"))?;
    read_usage(&tx, None, Some(bounds))
}

/// `bounds` holds the first microsecond and the one after the last.
pub(super) fn read_usage(
    tx: &Transaction<'_>,
    session_id: Option<&str>,
    bounds: Option<(i64, i64)>,
) -> Result<UsageTotals> {
    let (from, to) = bounds.unzip();
    let filter = params![session_id, from, to];
    let mut totals = tx.query_row(
        &format!(
            "{RESPONSES}
             SELECT count(*) AS responses,
                    count(*) FILTER (WHERE coalesce(prompt, completion, total, reasoning,
                                                    cached, cache_write) IS NULL) AS without_usage,
                    sum(prompt) AS prompt, sum(completion) AS completion,
                    sum(coalesce(total, prompt + completion)) AS total,
                    sum(reasoning) AS reasoning, sum(cached) AS cached,
                    sum(cache_write) AS cache_write
             FROM response"
        ),
        filter,
        |row| {
            Ok(UsageTotals {
                responses: row.get("responses")?,
                responses_without_usage: row.get("without_usage")?,
                prompt_tokens: row.get("prompt")?,
                completion_tokens: row.get("completion")?,
                total_tokens: row.get("total")?,
                reasoning_tokens: row.get("reasoning")?,
                cached_tokens: row.get("cached")?,
                cache_write_tokens: row.get("cache_write")?,
                models: Vec::new(),
            })
        },
    )?;
    let mut statement = tx.prepare(&format!(
        "{RESPONSES}
         SELECT served_model, count(*) AS responses FROM response
         GROUP BY served_model ORDER BY responses DESC, served_model ASC"
    ))?;
    totals.models = statement
        .query_map(filter, |row| {
            Ok(ModelResponseCount {
                served_model: row.get("served_model")?,
                responses: row.get("responses")?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?;
    Ok(totals)
}
