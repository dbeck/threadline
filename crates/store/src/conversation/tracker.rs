mod apply;
mod matching;
mod request;
mod response;
mod threads;
mod turns;

use std::collections::{BTreeMap, HashMap};

use super::input::*;
use super::rows::*;
use crate::ids;
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum Protocol {
    OpenAi,
    Anthropic,
    Raw,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct HistoryEntry {
    kind: String,
    id: String,
    hash: String,
    is_message: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Session {
    id: String,
    started_ts_us: i64,
    last_ts_us: i64,
    next_turn_seq: i64,
    group: Option<SessionGroup>,
    active_turn: Option<String>,
    active_side_turn: Option<ActiveSideTurn>,
    history: Vec<HistoryEntry>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ActiveSideTurn {
    turn_id: String,
    prompt: Vec<(String, String)>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Exchange {
    id: String,
    connection_id: Option<String>,
    session_id: String,
    turn_id: String,
    harness_session: Option<HarnessIdentity>,
    request_headers: RequestHeaders,
    response_headers: ResponseHeaders,
    ts_us: i64,
    // Source timestamps can tie. Replay sees starts in the same writer order.
    start_order: usize,
    // A transport exchange can end while the turn still awaits a tool result.
    last_open_input_us: Option<i64>,
    pending: Vec<Call>,
    thread_request: Option<Box<Request>>,
    #[serde(skip)]
    blocks: BTreeMap<usize, (Option<String>, Section)>,
    // The exchange whose thread anchor completed this request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    continued_exchange: Option<String>,
    protocol: Protocol,
    thread: Vec<(String, String)>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RequestHeaders {
    user_agent: Option<String>,
    sdk_fingerprint: Option<String>,
    retry_count: Option<i64>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ResponseHeaders {
    provider_request_id: Option<String>,
    lb_request_id: Option<String>,
    provider_receive_time: Option<String>,
}

#[derive(Default)]
struct ResponseCompletion {
    response_id: Option<String>,
    created: Option<i64>,
    model: Option<String>,
    usage: Option<Usage>,
    clean: bool,
    finish_reason: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Turn {
    turn_id: String,
    session_id: String,
    seq: i64,
    kind: String,
    status: String,
    end_reason: Option<String>,
    started_ts_us: i64,
    ended_ts_us: Option<i64>,
    next_seq: i64,
    history_start: usize,
    opening_hash: Option<String>,
    context: Option<String>,
}

const TURN_WORK: &str = "work";
const TURN_HISTORY: &str = "history";
const TURN_COMPACTION: &str = "compaction";
const TURN_SIDE: &str = "side";
const END_SUPERSEDED: &str = "superseded";
const END_SESSION_END: &str = "session_end";

#[derive(Default, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CallTarget {
    session_id: String,
    step_id: String,
    content_hash: String,
    answered: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ThreadAnchor {
    exchange_id: String,
    request: Box<Request>,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ConversationTracker {
    sessions: HashMap<String, Session>,
    turns: HashMap<String, Turn>,
    exchanges: HashMap<String, Exchange>,
    #[serde(skip)]
    next_start_order: usize,
    steps: HashMap<String, (String, String)>,
    sections: super::checkpoint::EmptyMap,
    threads: HashMap<String, Vec<ThreadAnchor>>,
    harness_sessions: HashMap<String, String>,
    harness_of: HashMap<String, String>,
    adoptions: HashMap<String, Vec<(String, Vec<String>)>>,
    history_turns: HashMap<String, String>,
    #[serde(with = "call_pairs")]
    calls: HashMap<(Protocol, String), Vec<CallTarget>>,
    sessions_made: u64,
}

// JSON object keys cannot represent the (protocol, provider ID) pair.
mod call_pairs {
    use super::*;
    use serde::{Deserializer, Serializer};

    type Calls = HashMap<(Protocol, String), Vec<CallTarget>>;

    pub(super) fn serialize<S: Serializer>(
        calls: &Calls,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(calls.iter())
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Calls, D::Error> {
        let pairs = Vec::<((Protocol, String), Vec<CallTarget>)>::deserialize(deserializer)?;
        Ok(pairs.into_iter().collect())
    }
}

impl ConversationTracker {
    pub(super) fn resume_start_order(&mut self) {
        self.next_start_order = self
            .exchanges
            .values()
            .map(|e| e.start_order)
            .max()
            .map_or(0, |order| order + 1);
    }

    pub(super) fn has_exchange(&self, id: &str) -> bool {
        self.exchanges.contains_key(id)
    }

    pub(super) fn release_finished(&mut self) {
        self.exchanges
            .retain(|_, e| !e.session_id.is_empty() || e.last_open_input_us.is_some());
    }

    pub(super) fn has_open_blocks(&self) -> bool {
        self.exchanges
            .values()
            .any(|exchange| !exchange.blocks.is_empty())
    }

    pub(super) fn unfinished(&self) -> Vec<(String, i64)> {
        let mut open: Vec<_> = self
            .exchanges
            .values()
            .filter_map(|e| {
                e.last_open_input_us
                    .map(|time| (e.start_order, e.id.clone(), time))
            })
            .collect();
        open.sort_by_key(|(order, _, _)| *order);
        open.into_iter().map(|(_, id, time)| (id, time)).collect()
    }

    pub(super) fn model_counts(&self) -> (i64, i64, i64) {
        (
            self.sessions.len() as i64,
            self.turns.len() as i64,
            self.steps.len() as i64,
        )
    }

    pub(super) fn checkpoint_references(&self) -> Result<BlobReferences<'_>> {
        let mut refs = BlobReferences::default();
        for session in self.sessions.values() {
            for entry in &session.history {
                refs.add(&entry.hash, None)?;
            }
        }
        for exchange in self.exchanges.values() {
            for call in &exchange.pending {
                refs.call(call)?;
            }
            if let Some(request) = &exchange.thread_request {
                refs.request(request)?;
            }
        }
        for anchor in self.threads.values().flatten() {
            refs.request(&anchor.request)?;
        }
        Ok(refs)
    }

    fn exchange_started(
        &mut self,
        exchange_id: &str,
        connection_id: Option<String>,
        protocol: Protocol,
        harness_session: Option<HarnessIdentity>,
        request_headers: RequestHeaders,
        ts_us: i64,
    ) {
        self.exchanges.insert(
            exchange_id.to_string(),
            Exchange {
                id: exchange_id.to_string(),
                connection_id,
                session_id: String::new(),
                turn_id: String::new(),
                harness_session,
                request_headers,
                response_headers: ResponseHeaders::default(),
                ts_us,
                start_order: self.next_start_order,
                last_open_input_us: Some(ts_us),
                thread_request: None,
                pending: Vec::new(),
                protocol,
                blocks: BTreeMap::new(),
                continued_exchange: None,
                thread: Vec::new(),
            },
        );
        self.next_start_order += 1;
    }

    fn upstream_responded(&mut self, exchange_id: &str, response_headers: ResponseHeaders) {
        if let Some(exchange) = self.exchanges.get_mut(exchange_id) {
            exchange.response_headers = response_headers;
        }
    }
    fn state_session(&mut self, exchange_id: &str, session_id: Option<HarnessIdentity>) {
        let Some(session_id) = session_id else {
            return;
        };
        if let Some(exchange) = self.exchanges.get_mut(exchange_id)
            && exchange.harness_session.is_none()
        {
            exchange.harness_session = Some(session_id);
        }
    }

    fn call(&mut self, exchange_id: &str, call: Call) {
        if let Some(exchange) = self.exchanges.get_mut(exchange_id) {
            let repeated = exchange.pending.iter().any(|pending| {
                pending.provider_id == call.provider_id
                    && pending.index == call.index
                    && pending.content_hash == call.content_hash
            });
            if !repeated {
                exchange.pending.push(call);
            }
        }
    }
}

impl RequestMessage {
    fn opens_turn(&self) -> bool {
        self.opens_turn.unwrap_or(self.role == "user")
    }

    fn is_summary(&self) -> bool {
        self.role == "user"
            && !self.compaction_turn
            && self
                .blocks
                .iter()
                .any(|block| block.kind == section::SUMMARY)
    }

    // Its extra fields are stored, but it has nothing that could match a history.
    fn is_empty_answer(&self) -> bool {
        self.role == "assistant" && self.runs.is_empty() && self.calls.is_empty()
    }

    fn step_kind(&self) -> &'static str {
        match self.role.as_str() {
            "tool" | "function" => kind::TOOL_RESULT,
            "assistant" => kind::PROSE,
            "system_message" => kind::SYSTEM_MESSAGE,
            _ if self.is_summary() => kind::COMPACTION_SUMMARY,
            _ => kind::USER_MESSAGE,
        }
    }

    // Tool output and summaries may quote reasoning tags literally.
    fn written_runs(&self) -> Vec<Run> {
        let split_by_delimiters = self.role != "assistant"
            && self.runs.iter().any(|run| run.inline && run.kind.is_none());
        if matches!(self.role.as_str(), "tool" | "function")
            || self.is_summary()
            || split_by_delimiters
        {
            vec![Run {
                inline: false,
                extra_hash: None,
                content_hash: self.content_hash.clone(),
                bytes: self.bytes,
                kind: None,
                provider_type: None,
                provider_id: None,
                provider_index: None,
            }]
        } else {
            self.runs.clone()
        }
    }

    fn run_kind<'a>(&self, run: &'a Run) -> &'a str {
        match run.kind.as_deref() {
            Some(kind) => kind,
            None if run.inline => kind::INLINE_THINKING,
            None => self.step_kind(),
        }
    }

    fn written(&self) -> Vec<(String, String)> {
        self.written_runs()
            .iter()
            .map(|run| (self.run_kind(run).to_string(), run.content_hash.clone()))
            .collect()
    }

    fn units(&self) -> Vec<(String, String)> {
        let mut units = self.written();
        units.extend(
            self.calls
                .iter()
                .map(|call| (kind::TOOL_CALL.to_string(), call.content_hash.clone())),
        );
        units
    }
}

fn common_units(stored: &[(String, String)], incoming: &[(String, String)]) -> usize {
    stored
        .iter()
        .zip(incoming)
        .take_while(|(stored, incoming)| {
            stored.1 == incoming.1 && same_kind(&stored.0, &incoming.0)
        })
        .count()
}

// A compacted answer can return as prose or a user-supplied summary.
fn same_kind(stored: &str, replayed: &str) -> bool {
    stored == replayed
        || matches!(
            (stored, replayed),
            (kind::COMPACTION_SUMMARY, kind::PROSE)
                | (kind::PROSE, kind::COMPACTION_SUMMARY)
                | (kind::USER_MESSAGE, kind::COMPACTION_SUMMARY)
                | (kind::COMPACTION_SUMMARY, kind::USER_MESSAGE)
        )
}

impl Request {
    fn conversation(&self) -> impl Iterator<Item = &RequestMessage> {
        self.messages
            .iter()
            .filter(|message| message.role != "system" && !message.is_empty_answer())
    }

    fn systems(&self) -> impl Iterator<Item = &RequestMessage> {
        self.messages
            .iter()
            .filter(|message| message.role == "system")
    }
}

fn turn_row(turn: &Turn) -> TurnRow {
    TurnRow {
        turn_id: turn.turn_id.clone(),
        session_id: turn.session_id.clone(),
        seq: turn.seq,
        kind: turn.kind.clone(),
        status: turn.status.clone(),
        end_reason: turn.end_reason.clone(),
        started_ts_us: turn.started_ts_us,
        ended_ts_us: turn.ended_ts_us,
    }
}

mod kind {
    pub const USER_CONTEXT: &str = "UserContext";
    pub const USER_MESSAGE: &str = "UserMessage";
    pub const COMPACTION_SUMMARY: &str = "CompactionSummary";
    pub const THINKING: &str = "Thinking";
    pub const INLINE_THINKING: &str = "InlineThinking";
    pub const TOOL_CALL: &str = "ToolCall";
    pub const TOOL_RESULT: &str = "ToolResult";
    pub const PROSE: &str = "Prose";
    pub const SYSTEM_MESSAGE: &str = "SystemMessage";
    pub const PROVIDER_TOOL_CALL: &str = "ProviderToolCall";
}

mod direction {
    pub const REQUEST: &str = "request";
    pub const RESPONSE: &str = "response";
}

mod section {
    pub const SYSTEM_PROMPT: &str = "SystemPrompt";
    pub const TOOL_DEFINITIONS: &str = "ToolDefinitions";
    pub const CONVERSATION: &str = "Conversation";
    pub const SUMMARY: &str = "Summary";
    pub const PROVIDER_CONTEXT: &str = "ProviderContext";
}

mod provenance {
    pub const OBSERVED: &str = "observed";
    pub const RECALLED: &str = "recalled";
}

mod turn_status {
    pub const ACTIVE: &str = "active";
    pub const COMPLETED: &str = "completed";
    pub const TERMINATED: &str = "terminated";
}
