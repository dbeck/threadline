pub(crate) mod checkpoint;
mod events;
mod input;
mod rows;
mod tracker;

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Instant;

use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use uuid::Uuid;

use crate::raw::append::RawAppend;
use crate::{EventRecord, Store, blobs, ids, raw};
pub use events::{ModelEvent, ModelEventKind};
pub use input::*;
use rows::ConversationUpdate;
pub use rows::{SectionRow, SessionRow, StepRow, TurnRow};
use tracker::ConversationTracker;

/// Holds the exclusive writer lock. After a failed write, drop the writer
/// and reopen the store before submitting more evidence.
pub struct ConversationStore {
    store: Store,
    failed: bool,
    tracker: ConversationTracker,
    position: i64,
    last_checkpoint: Instant,
    dirty: bool,
}

#[derive(Clone, Copy)]
pub enum IssueKind {
    Unparsed,
    Ambiguous,
    Interrupted,
    Unresolved,
}

impl IssueKind {
    fn name(self) -> &'static str {
        match self {
            Self::Unparsed => "unparsed",
            Self::Ambiguous => "ambiguous",
            Self::Interrupted => "interrupted",
            Self::Unresolved => "unresolved",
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

pub struct ParsedCapture {
    exchange_id: Uuid,
    source_key: String,
    pub inputs: Vec<ParsedEvent>,
    issues: Vec<(String, CaptureIssue)>,
    content: BTreeMap<String, (String, Vec<u8>)>,
}

impl ParsedCapture {
    pub fn new(exchange_id: Uuid, sequence: u64) -> Self {
        Self::from_source(
            exchange_id,
            raw::event_id(&exchange_id.to_string(), sequence),
        )
    }

    fn from_source(exchange_id: Uuid, source_key: String) -> Self {
        Self {
            exchange_id,
            source_key,
            inputs: Vec::new(),
            issues: Vec::new(),
            content: BTreeMap::new(),
        }
    }

    pub fn add_content(&mut self, kind: &str, bytes: impl Into<Vec<u8>>) -> String {
        let bytes = bytes.into();
        let hash = blobs::hash(&bytes);
        self.content
            .entry(hash.clone())
            .or_insert_with(|| (kind.to_owned(), bytes));
        hash
    }

    pub fn issue(&mut self, issue: CaptureIssue) {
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

    fn check_issues(&self) -> Result<()> {
        let references = self.inputs.iter().filter_map(|event| match event {
            ParsedEvent::CaptureIssue { issue_id, ts_us } => Some((issue_id, *ts_us)),
            _ => None,
        });
        ensure!(
            references.eq(self.issues.iter().map(|(id, issue)| (id, issue.ts_us))),
            "capture issue must be supplied through ParsedCapture::issue"
        );
        for (_, issue) in &self.issues {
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
        Ok(())
    }

    fn recorded_start(&self, db: &Connection, exchange: &str) -> Result<Option<ParsedEvent>> {
        if self
            .inputs
            .iter()
            .all(|input| matches!(input, ParsedEvent::CaptureIssue { .. }))
        {
            return Ok(None);
        }
        let mut statement = db.prepare_cached(
            "SELECT inputs_json FROM parsed_change WHERE exchange_id=?1 ORDER BY change_seq",
        )?;
        let mut rows = statement.query([exchange])?;
        while let Some(row) = rows.next()? {
            let inputs: Vec<ParsedEvent> = serde_json::from_str(row.get_ref(0)?.as_str()?)?;
            if let Some(start) = inputs
                .into_iter()
                .find(|i| matches!(i, ParsedEvent::ExchangeStarted { .. }))
            {
                return Ok(Some(start));
            }
        }
        Ok(None)
    }

    fn existing(&self, db: &Connection) -> Result<Option<i64>> {
        let row = db
            .query_row(
                "SELECT change_seq, exchange_id, parser_version, tracker_version, inputs_json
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
        let Some((seq, exchange, parser_version, tracker_version, json)) = row else {
            return Ok(None);
        };
        let recorded = serde_json::from_str::<Vec<ParsedEvent>>(&json)?;
        ensure!(
            exchange == self.exchange_id.to_string()
                && parser_version == 1
                && tracker_version == 1
                && recorded.starts_with(&self.inputs),
            "conflicting parsed evidence for {}",
            self.source_key
        );
        // Correlation issues are generated after attribution. A retry supplies
        // the original facts and must not run attribution a second time.
        for (offset, extra) in recorded[self.inputs.len()..].iter().enumerate() {
            let ParsedEvent::CaptureIssue { issue_id, ts_us } = extra else {
                anyhow::bail!("conflicting parsed evidence for {}", self.source_key);
            };
            let kind: Option<String> = db
                .query_row(
                    "SELECT kind FROM capture_issue WHERE issue_id=?1
                     AND exchange_id=?2 AND ts_us=?3 AND stage='correlation'
                     AND kind IN ('ambiguous', 'unresolved')",
                    params![issue_id, exchange, ts_us],
                    |r| r.get(0),
                )
                .optional()?;
            let expected = kind.map(|kind| {
                ids::issue(
                    *ts_us,
                    &exchange,
                    &self.source_key,
                    self.inputs.len() + offset,
                    "correlation",
                    &kind,
                    self.issues.len() + offset,
                )
            });
            ensure!(
                expected.as_ref() == Some(issue_id)
                    && self.inputs.iter().any(|input| {
                        matches!(input, ParsedEvent::RequestComplete { ts_us: time, .. } if time == ts_us)
                    }),
                "conflicting parsed evidence for {}",
                self.source_key
            );
        }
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

    fn check_content(
        &self,
        store: &Store,
        updates: &[ConversationUpdate],
        retry: bool,
    ) -> Result<()> {
        let mut references = input::BlobReferences::default();
        for input in &self.inputs {
            input.check(&mut references)?;
        }
        ensure!(
            self.content
                .keys()
                .all(|h| references.0.contains_key(h.as_str())),
            "unreferenced parsed content"
        );

        for update in updates {
            update.references(&mut references)?;
        }
        for (hash, size) in &references.0 {
            let actual = match self.content.get(*hash) {
                Some((_, bytes)) if !retry => bytes.len(),
                _ => store.get(hash)?.len(),
            };
            ensure!(
                size.is_none_or(|n| n == actual as i64),
                "incorrect content length for {hash}"
            );
        }
        Ok(())
    }

    fn insert(
        &self,
        tx: &Transaction<'_>,
        exchange: &str,
        updates: &[ConversationUpdate],
    ) -> Result<Option<i64>> {
        if self.inputs.is_empty() {
            return Ok(None);
        }
        tx.execute(
            "INSERT INTO parsed_change(source_key, exchange_id, parser_version,
                                       tracker_version, inputs_json)
             VALUES (?1, ?2, 1, 1, ?3)",
            params![
                self.source_key,
                exchange,
                serde_json::to_string(&self.inputs)?
            ],
        )?;
        let position = tx.last_insert_rowid();
        ensure!(
            tx.execute(
                "UPDATE meta SET value=?1 WHERE key='parsed_change_head'",
                [position.to_string()]
            )? == 1,
            "missing parsed change position"
        );
        for update in updates {
            rows::write_rows(tx, exchange, update)?;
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
        let store = Store::open(root)?;
        let (mut tracker, saved) = checkpoint::load(&store.db)?;
        let position = checkpoint::replay(&store, &mut tracker, saved)?;
        // A streamed outcome can precede a transport terminal in the replay tail.
        tracker.release_finished();
        let mut writer = Self {
            store,
            failed: false,
            tracker,
            position,
            last_checkpoint: Instant::now(),
            dirty: position != saved,
        };
        let unfinished = writer.tracker.unfinished();
        for (id, ts_us) in unfinished {
            let mut capture =
                ParsedCapture::from_source(raw::parse_exchange_id(&id)?, format!("recovery:{id}"));
            capture.issue(CaptureIssue {
                ts_us,
                stage: "recovery",
                kind: IssueKind::Interrupted,
                detail: "exchange interrupted before completion",
                candidates: Vec::new(),
            });
            writer.apply(capture, None)?;
        }
        Ok(writer)
    }

    /// Close explicitly to receive any error saving the final checkpoint.
    pub fn close(mut self) -> Result<()> {
        ensure!(!self.failed, "conversation writer failed");
        self.save_on_close()
    }

    fn save_on_close(&mut self) -> Result<()> {
        if self.dirty && !self.tracker.has_open_blocks() {
            self.dirty = false;
            checkpoint::save(&self.store.db, &self.tracker, self.position)?;
        }
        Ok(())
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
        let mut capture = ParsedCapture::new(exchange_id, sequence);
        capture.issue(issue);
        let (position, _) = self.apply(capture, raw)?;
        position.context("missing issue position")
    }

    /// Returns the committed change sequence and model events in delivery order.
    /// Retrying an identical source returns its position without emitting events.
    pub fn apply(
        &mut self,
        capture: ParsedCapture,
        raw: Option<EventRecord<'_>>,
    ) -> Result<(Option<i64>, Vec<ModelEvent>)> {
        ensure!(!self.failed, "conversation writer failed");
        // A panic can leave the tracker ahead of the transaction.
        self.failed = true;
        let result = self.write(capture, raw)?;
        self.failed = false;
        Ok(result)
    }

    fn write(
        &mut self,
        mut capture: ParsedCapture,
        event: Option<EventRecord<'_>>,
    ) -> Result<(Option<i64>, Vec<ModelEvent>)> {
        raw::validate_exchange_id(capture.exchange_id)?;
        let exchange = capture.exchange_id.to_string();
        let recorded_start = if self.tracker.has_exchange(&exchange) {
            None
        } else {
            capture.recorded_start(&self.store.db, &exchange)?
        };
        let released = recorded_start.is_some();
        self.tracker
            .resolve_identity(&exchange, &mut capture.inputs, recorded_start);
        capture.check_issues()?;
        let store = &mut self.store;
        let existing = capture.existing(&store.db)?;
        let raw = capture.check_raw(store, event, existing.is_some())?;
        if let Some(seq) = existing {
            capture.check_content(store, &[], true)?;
            return Ok((Some(seq), Vec::new()));
        }
        ensure!(!released, "input after exchange completion");
        if capture.inputs.is_empty() && raw.is_none() {
            ensure!(capture.content.is_empty(), "content without parsed input");
            return Ok((None, Vec::new()));
        }
        let (updates, issues) = self.tracker.apply(
            &exchange,
            &capture.inputs,
            |id, _| {
                Ok(capture
                    .issues
                    .iter()
                    .any(|(key, issue)| key == id && matches!(issue.kind, IssueKind::Interrupted)))
            },
            |hash| match capture.content.get(hash) {
                Some((_, bytes)) => Ok(std::str::from_utf8(bytes)?.to_owned()),
                None => Ok(String::from_utf8(store.get(hash)?)?),
            },
        )?;
        for issue in issues {
            capture.issue(issue);
        }
        capture.check_content(store, &updates, false)?;
        let raw_blob = match &raw {
            Some(event) => event.publish(store)?,
            None => None,
        };
        let mut prepared = Vec::new();
        for (hash, (kind, bytes)) in std::mem::take(&mut capture.content) {
            if raw_blob.as_ref().is_some_and(|blob| blob.hash == hash) {
                continue;
            }
            let blob = store.prepare_blob(hash, &bytes)?;
            if !blob.indexed {
                prepared.push((kind, blob));
            }
        }
        let tx = store
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        for (kind, blob) in prepared {
            blob.register(&tx, &kind)?;
        }
        let position = capture.insert(&tx, &exchange, &updates)?;
        if let Some(event) = raw {
            event.insert(&tx, raw_blob.as_ref())?;
        }
        let due = self.last_checkpoint.elapsed() >= checkpoint::INTERVAL;
        if let Some(position) = position {
            self.position = position;
            self.dirty = true;
            if due && !self.tracker.has_open_blocks() {
                checkpoint::save(&tx, &self.tracker, position)?;
                self.dirty = false;
                self.last_checkpoint = Instant::now();
            }
        }
        tx.commit()?;
        let mut events = Vec::new();
        for update in updates {
            update.events(&mut events);
        }
        Ok((position, events))
    }
}

impl Drop for ConversationStore {
    fn drop(&mut self) {
        if !self.failed && !std::thread::panicking() {
            let _ = self.save_on_close();
        }
    }
}
