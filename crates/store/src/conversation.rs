mod input;
mod rows;

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::path::Path;

use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use uuid::Uuid;

use crate::capture::{RawAppend, sync_blob};
use crate::{EventRecord, Store, blobs, ids, raw, schema};
use input::ParsedEvent;
use rows::Derived;

/// Holds the exclusive writer lock. After a failed write, drop the writer
/// and reopen the store before submitting more evidence.
pub struct ConversationStore {
    store: Store,
    failed: bool,
}

#[derive(Clone, Copy)]
pub enum IssueKind {
    Unparsed,
    Ambiguous,
    Interrupted,
}

impl IssueKind {
    fn name(self) -> &'static str {
        match self {
            Self::Unparsed => "unparsed",
            Self::Ambiguous => "ambiguous",
            Self::Interrupted => "interrupted",
        }
    }
}

pub struct CaptureIssue {
    pub ts_us: i64,
    pub stage: &'static str,
    pub kind: IssueKind,
    pub detail: &'static str,
    pub candidates: Vec<String>,
}

struct Batch<'a> {
    exchange_id: Uuid,
    source_key: String,
    inputs: Vec<ParsedEvent>,
    issues: Vec<(String, CaptureIssue)>,
    content: Vec<(&'a str, &'a [u8])>,
}

impl<'a> Batch<'a> {
    fn new(exchange_id: Uuid, sequence: u64) -> Self {
        Self {
            exchange_id,
            source_key: raw::event_id(&exchange_id.to_string(), sequence),
            inputs: Vec::new(),
            issues: Vec::new(),
            content: Vec::new(),
        }
    }

    fn issue(&mut self, issue: CaptureIssue) {
        let id = ids::issue(
            issue.ts_us,
            &self.exchange_id.to_string(),
            &self.source_key,
            self.inputs.len(),
            issue.stage,
            issue.kind.name(),
            self.issues.len(),
        );
        self.inputs.push(ParsedEvent::CaptureIssue {
            ts_us: issue.ts_us,
            issue_id: id.clone(),
        });
        self.issues.push((id, issue));
    }

    fn existing(&self, db: &Connection) -> Result<Option<i64>> {
        let row = db
            .query_row(
                "SELECT change_seq, exchange_id, parser_version, derivation_version, inputs_json
                 FROM parsed_change WHERE source_key=?1",
                [&self.source_key],
                |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get::<_, i64>(3)?,
                        r.get::<_, String>(4)?,
                    ))
                },
            )
            .optional()?;
        let Some((seq, exchange, parser, derivation, json)) = row else {
            return Ok(None);
        };
        ensure!(
            exchange == self.exchange_id.to_string()
                && parser == 1
                && derivation == 1
                && serde_json::from_str::<Vec<ParsedEvent>>(&json)? == self.inputs,
            "conflicting parsed evidence for {}",
            self.source_key
        );
        for (id, issue) in &self.issues {
            let matches: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM capture_issue
                 WHERE issue_id=?1 AND exchange_id=?2 AND ts_us=?3
                 AND stage=?4 AND kind=?5 AND detail=?6 AND candidates_json IS ?7)",
                params![
                    id,
                    exchange,
                    issue.ts_us,
                    issue.stage,
                    issue.kind.name(),
                    issue.detail,
                    issue.candidates_json()?
                ],
                |r| r.get(0),
            )?;
            ensure!(matches, "conflicting issue {id}");
        }
        Ok(Some(seq))
    }

    fn check_raw<'event>(
        &self,
        store: &Store,
        event: Option<EventRecord<'event>>,
        retry: bool,
    ) -> Result<Option<RawAppend<'event>>> {
        let Some(event) = event else {
            if !retry && !self.inputs.is_empty() {
                let retained: bool = store.db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM event WHERE event_id=?1)",
                    [&self.source_key],
                    |row| row.get(0),
                )?;
                ensure!(
                    !retained,
                    "cannot add parsed facts to a previous raw occurrence"
                );
            }
            return Ok(None);
        };
        ensure!(
            event.exchange_id == self.exchange_id
                && self.source_key == raw::event_id(&self.exchange_id.to_string(), event.sequence),
            "raw and parsed sources disagree"
        );
        ensure!(
            matches!(
                event.type_name,
                raw::REQUEST_STARTED
                    | raw::REQUEST_CHUNK
                    | raw::REQUEST_COMPLETE
                    | raw::RESPONSE_STARTED
                    | raw::RESPONSE_CHUNK
                    | raw::COMPLETED
                    | raw::FAILED
            ),
            "unknown raw event type"
        );
        let append = RawAppend::new(store, event)?;
        ensure!(
            append.is_some() || retry || self.inputs.is_empty(),
            "cannot add parsed facts to a previous raw occurrence"
        );
        ensure!(!retry || append.is_none(), "cannot backfill raw evidence");
        Ok(append)
    }

    fn checked_content(
        &self,
        store: &Store,
        derived: &[Derived],
        retry: bool,
    ) -> Result<BTreeMap<String, (&'a str, &'a [u8])>> {
        let mut content = BTreeMap::new();
        for &(kind, bytes) in &self.content {
            content.entry(blobs::hash(bytes)).or_insert((kind, bytes));
        }
        let mut references = input::BlobReferences::default();
        for input in &self.inputs {
            input.check(&mut references)?;
        }
        ensure!(
            content
                .keys()
                .all(|h| references.0.contains_key(h.as_str())),
            "unreferenced parsed content"
        );
        for model in derived {
            model.references(&mut references)?;
        }
        for (hash, size) in &references.0 {
            let actual = match content.get(*hash) {
                Some((_, bytes)) if !retry => bytes.len(),
                _ => store.get(hash)?.len(),
            };
            ensure!(
                size.is_none_or(|n| n == actual as i64),
                "incorrect content length for {hash}"
            );
        }
        Ok(content)
    }

    fn insert(
        &self,
        tx: &Transaction<'_>,
        exchange: &str,
        derived: &[Derived],
    ) -> Result<Option<i64>> {
        if self.inputs.is_empty() {
            return Ok(None);
        }
        tx.execute(
            "INSERT INTO parsed_change(source_key, exchange_id, parser_version,
                                       derivation_version, inputs_json)
             VALUES (?1, ?2, 1, 1, ?3)",
            params![
                self.source_key,
                exchange,
                serde_json::to_string(&self.inputs)?
            ],
        )?;
        let position = tx.last_insert_rowid();
        for model in derived {
            rows::write_rows(tx, exchange, model)?;
        }
        for (id, issue) in &self.issues {
            tx.execute(
                "INSERT INTO capture_issue(issue_id, exchange_id, ts_us, stage, kind,
                                           detail, candidates_json)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    id,
                    exchange,
                    issue.ts_us,
                    issue.stage,
                    issue.kind.name(),
                    issue.detail,
                    issue.candidates_json()?
                ],
            )?;
        }
        Ok(Some(position))
    }
}

impl CaptureIssue {
    fn candidates_json(&self) -> Result<Option<String>> {
        if self.candidates.is_empty() {
            Ok(None)
        } else {
            Ok(Some(serde_json::to_string(&self.candidates)?))
        }
    }
}

impl ConversationStore {
    pub fn open(root: impl AsRef<Path>) -> Result<Self> {
        Ok(Self {
            store: Store::open_writer(root.as_ref(), schema::Writer::Conversation)?,
            failed: false,
        })
    }

    /// Record an exchange that could not be parsed or attributed. The diagnostic
    /// must not include credentials or unparsed body text.
    pub fn record_issue(
        &mut self,
        exchange_id: Uuid,
        sequence: u64,
        issue: CaptureIssue,
        raw: Option<EventRecord<'_>>,
    ) -> Result<i64> {
        let mut batch = Batch::new(exchange_id, sequence);
        batch.issue(issue);
        let (position, _) = self.apply(batch, raw, |_| Ok(Vec::new()))?;
        position.context("missing issue position")
    }

    fn apply(
        &mut self,
        batch: Batch<'_>,
        raw: Option<EventRecord<'_>>,
        derive: impl FnOnce(&[ParsedEvent]) -> Result<Vec<Derived>>,
    ) -> Result<(Option<i64>, Vec<Derived>)> {
        ensure!(!self.failed, "conversation writer failed");
        // A panic during derivation can leave state ahead of the transaction.
        self.failed = true;
        let result = self.write(batch, raw, derive)?;
        self.failed = false;
        Ok(result)
    }

    fn write(
        &mut self,
        batch: Batch<'_>,
        event: Option<EventRecord<'_>>,
        derive: impl FnOnce(&[ParsedEvent]) -> Result<Vec<Derived>>,
    ) -> Result<(Option<i64>, Vec<Derived>)> {
        raw::validate_exchange_id(batch.exchange_id)?;
        let exchange = batch.exchange_id.to_string();
        let store = &mut self.store;
        let existing = batch.existing(&store.db)?;
        let raw = batch.check_raw(store, event, existing.is_some())?;
        if let Some(seq) = existing {
            batch.checked_content(store, &[], true)?;
            return Ok((Some(seq), Vec::new()));
        }
        for (_, issue) in &batch.issues {
            ensure!(
                (1..=64).contains(&issue.stage.len())
                    && issue
                        .stage
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b == b'_')
                    && issue.detail.len() <= 512
                    && !issue.detail.contains(char::is_control),
                "invalid capture diagnostic"
            );
        }
        let derived = if batch.inputs.is_empty() {
            ensure!(batch.content.is_empty(), "content without parsed input");
            if raw.is_none() {
                return Ok((None, Vec::new()));
            }
            Vec::new()
        } else {
            derive(&batch.inputs)?
        };
        let content = batch.checked_content(store, &derived, false)?;
        let raw_blob = match &raw {
            Some(event) => event.publish(store, sync_blob)?,
            None => None,
        };
        let mut prepared = Vec::new();
        for (hash, (kind, bytes)) in content {
            if raw_blob.as_ref().is_some_and(|blob| blob.hash == hash) {
                continue;
            }
            let blob = store.prepare_blob(hash, bytes)?;
            if !blob.indexed {
                sync_blob(&store.root.join("blobs").join(&blob.relative), &store.root)?;
                prepared.push((kind, blob));
            }
        }
        let tx = store
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        for (kind, blob) in prepared {
            blob.register(&tx, kind)?;
        }
        let position = batch.insert(&tx, &exchange, &derived)?;
        if let Some(event) = raw {
            event.insert(&tx, raw_blob.as_ref())?;
        }
        tx.commit()?;
        Ok((position, derived))
    }
}
