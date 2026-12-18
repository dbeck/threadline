//! Parsed inputs retain order and provider identity. Each extra_hash names the
//! sanitized fields left over at that scope after extracting known values.

use std::collections::BTreeMap;

use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RequestMessage {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub extra_hash: Option<String>,
    pub role: String,
    pub opens_turn: Option<bool>,
    pub compaction_turn: bool,
    pub side_turn: bool,
    pub content_hash: String,
    pub bytes: i64,
    pub tool_call_id: Option<String>,
    pub calls: Vec<Call>,
    pub blocks: Vec<Block>,
    pub runs: Vec<Run>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Run {
    pub inline: bool,
    pub content_hash: String,
    pub bytes: i64,
    pub kind: Option<String>,
    pub provider_type: Option<String>,
    pub provider_id: Option<String>,
    pub provider_index: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub extra_hash: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Block {
    pub kind: String,
    pub content_hash: String,
    pub bytes: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub extra_hash: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Call {
    pub provider_id: String,
    pub index: i64,
    pub name: String,
    pub content_hash: String,
    pub bytes: i64,
    pub provider_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub extra_hash: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ThreadRef {
    pub kind: String,
    pub previous_message_id: Option<String>,
    pub object: serde_json::Value,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Correlation {
    pub status: String,
    pub candidates: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub extra_hash: Option<String>,
    pub model: Option<String>,
    pub cache_retention: Option<String>,
    pub messages: Vec<RequestMessage>,
    pub tools: Option<String>,
    pub tools_bytes: Option<i64>,
    pub params: Option<String>,
    pub thread: Option<ThreadRef>,
    pub provider_context: Option<String>,
    pub provider_context_bytes: Option<i64>,
    pub unresolved_thread: bool,
    pub correlation: Option<Correlation>,
    pub group: Option<SessionGroup>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionGroup {
    pub session_id: String,
    pub device_id: Option<String>,
    pub account_uuid: Option<String>,
    pub role: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Usage {
    pub prompt_tokens: Option<i64>,
    pub completion_tokens: Option<i64>,
    pub total_tokens: Option<i64>,
    pub reasoning_tokens: Option<i64>,
    pub cached_tokens: Option<i64>,
    pub cache_write_tokens: Option<i64>,
    pub cache_write_5m_tokens: Option<i64>,
    pub cache_write_1h_tokens: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub extra_hash: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Section {
    pub kind: String,
    pub content_hash: String,
    pub bytes: i64,
    pub provider_id: Option<String>,
    pub provider_index: Option<i64>,
    pub provider_type: Option<String>,
    pub call_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub extra_hash: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResponseOutcome {
    Complete,
    Incomplete,
    ProviderError,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HarnessIdentity {
    pub harness_id: String,
    pub source: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ParsedEvent {
    ExchangeStarted {
        ts_us: i64,
        connection_id: Option<String>,
        method: String,
        path: Option<String>,
        protocol: String,
        identity: Option<HarnessIdentity>,
        user_agent: Option<String>,
        sdk_fingerprint: Option<String>,
        retry_count: Option<i64>,
        anthropic_version: Option<String>,
        anthropic_beta: Vec<String>,
    },
    RequestComplete {
        ts_us: i64,
        complete: bool,
        body_bytes: i64,
        identity: Option<HarnessIdentity>,
        request: Option<Box<Request>>,
    },
    UpstreamResponded {
        ts_us: i64,
        status: u16,
        streaming: bool,
        content_encoding: Option<String>,
        provider_request_id: Option<String>,
        lb_request_id: Option<String>,
        provider_receive_time: Option<String>,
    },
    ToolCall {
        ts_us: i64,
        call: Call,
    },
    ResponseBlock {
        ts_us: i64,
        ordinal: usize,
        name: Option<String>,
        block: Section,
    },
    ResponseComplete {
        ts_us: i64,
        sections: Vec<Section>,
        finish_reason: Option<String>,
        response_id: Option<String>,
        response_created: Option<i64>,
        served_model: Option<String>,
        usage: Option<Usage>,
        provider_message: Option<String>,
        outcome: ResponseOutcome,
        res_bytes: i64,
        #[serde(skip_serializing_if = "Option::is_none")]
        extra_hash: Option<String>,
    },
    ExchangeFinished {
        ts_us: i64,
        req_bytes: i64,
        res_bytes: i64,
        duration_ms: i64,
        sections: Vec<Section>,
    },
    UpstreamFailed {
        ts_us: i64,
        req_bytes: Option<i64>,
        res_bytes: Option<i64>,
        duration_ms: Option<i64>,
        provider_status: Option<u16>,
        proxy_status: Option<u16>,
        cause: String,
        sections: Vec<Section>,
    },
    CaptureIssue {
        ts_us: i64,
        issue_id: String,
    },
}

#[derive(Default)]
pub(super) struct BlobReferences<'a>(pub BTreeMap<&'a str, Option<i64>>);

impl<'a> BlobReferences<'a> {
    pub(super) fn add(&mut self, hash: &'a str, bytes: Option<i64>) -> Result<()> {
        crate::blobs::validate_hash(hash)?;
        let size = self.0.entry(hash).or_insert(bytes);
        if let Some(bytes) = bytes {
            ensure!(
                bytes >= 0 && size.is_none_or(|n| n == bytes),
                "invalid content size for {hash}"
            );
            *size = Some(bytes);
        }
        Ok(())
    }

    pub(super) fn optional(&mut self, hash: &'a Option<String>, bytes: Option<i64>) -> Result<()> {
        if let Some(hash) = hash {
            self.add(hash, bytes)?;
        } else {
            ensure!(bytes.is_none(), "size without content");
        }
        Ok(())
    }

    pub(super) fn request(&mut self, request: &'a Request) -> Result<()> {
        self.optional(&request.tools, request.tools_bytes)?;
        self.optional(&request.params, None)?;
        self.optional(&request.provider_context, request.provider_context_bytes)?;
        self.optional(&request.extra_hash, None)?;
        for message in &request.messages {
            self.add(&message.content_hash, Some(message.bytes))?;
            self.optional(&message.extra_hash, None)?;
            for run in &message.runs {
                self.add(&run.content_hash, Some(run.bytes))?;
                self.optional(&run.extra_hash, None)?;
            }
            for block in &message.blocks {
                self.add(&block.content_hash, Some(block.bytes))?;
                self.optional(&block.extra_hash, None)?;
            }
            for call in &message.calls {
                self.call(call)?;
            }
        }
        Ok(())
    }

    pub(super) fn call(&mut self, call: &'a Call) -> Result<()> {
        self.add(&call.content_hash, Some(call.bytes))?;
        self.optional(&call.extra_hash, None)
    }

    fn section(&mut self, section: &'a Section) -> Result<()> {
        self.add(&section.content_hash, Some(section.bytes))?;
        self.optional(&section.extra_hash, None)
    }
}

impl ParsedEvent {
    pub(super) fn ts_us(&self) -> i64 {
        match self {
            Self::ExchangeStarted { ts_us, .. }
            | Self::RequestComplete { ts_us, .. }
            | Self::UpstreamResponded { ts_us, .. }
            | Self::ToolCall { ts_us, .. }
            | Self::ResponseBlock { ts_us, .. }
            | Self::ResponseComplete { ts_us, .. }
            | Self::ExchangeFinished { ts_us, .. }
            | Self::UpstreamFailed { ts_us, .. }
            | Self::CaptureIssue { ts_us, .. } => *ts_us,
        }
    }

    pub(super) fn check<'a>(&'a self, refs: &mut BlobReferences<'a>) -> Result<()> {
        match self {
            Self::ExchangeStarted { path, .. } => ensure!(
                !path.as_ref().is_some_and(|p| p.contains('?')),
                "query in request path"
            ),
            Self::RequestComplete {
                request: Some(request),
                ..
            } => {
                refs.request(request)?;
            }
            Self::ToolCall { call, .. } => refs.call(call)?,
            Self::ResponseBlock { block, .. } => refs.section(block)?,
            Self::ResponseComplete {
                sections,
                provider_message,
                usage,
                extra_hash,
                ..
            } => {
                refs.optional(provider_message, None)?;
                refs.optional(extra_hash, None)?;
                if let Some(usage) = usage {
                    refs.optional(&usage.extra_hash, None)?;
                }
                for section in sections {
                    refs.section(section)?;
                }
            }
            Self::ExchangeFinished { sections, .. } | Self::UpstreamFailed { sections, .. } => {
                if let Self::UpstreamFailed { cause, .. } = self {
                    ensure!(
                        !cause.is_empty()
                            && cause.len() <= 128
                            && cause.bytes().all(|b| b.is_ascii_lowercase() || b == b'_'),
                        "invalid failure cause"
                    );
                }
                for section in sections {
                    refs.section(section)?;
                }
            }
            Self::CaptureIssue { .. }
            | Self::RequestComplete { request: None, .. }
            | Self::UpstreamResponded { .. } => {}
        }
        Ok(())
    }
}

impl HarnessIdentity {
    pub fn from_headers<'a>(headers: impl IntoIterator<Item = (&'a str, &'a str)>) -> Option<Self> {
        const SESSION: [&str; 4] = [
            "session_id",
            "x-client-request-id",
            "x-session-affinity",
            "x-session-id",
        ];
        headers
            .into_iter()
            .filter(|(_, value)| !value.is_empty())
            .filter_map(|(name, value)| {
                let rank = SESSION
                    .iter()
                    .position(|header| header.eq_ignore_ascii_case(name))?;
                Some((rank, value))
            })
            .min_by_key(|(rank, _)| *rank)
            .map(|(rank, value)| Self {
                source: SESSION[rank].into(),
                harness_id: value.into(),
            })
    }

    pub fn from_cache_key(key: &str) -> Option<Self> {
        (!key.is_empty()).then(|| Self {
            source: "prompt_cache_key".into(),
            harness_id: key.into(),
        })
    }
}
