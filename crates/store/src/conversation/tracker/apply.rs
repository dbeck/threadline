use super::super::{CaptureIssue, IssueKind};
use super::*;

impl ConversationTracker {
    // The winning identity must travel with the request even when replay starts
    // after its headers. A body key can only fill an unstated identity.
    pub(in crate::conversation) fn resolve_identity(&self, id: &str, inputs: &mut [ParsedEvent]) {
        let mut stated = self
            .exchanges
            .get(id)
            .and_then(|e| e.harness_session.clone());
        for input in inputs {
            match input {
                ParsedEvent::ExchangeStarted { identity, .. } => stated = identity.clone(),
                ParsedEvent::RequestComplete { identity, .. } => {
                    if let Some(header) = &stated {
                        *identity = Some(header.clone());
                    }
                }
                _ => {}
            }
        }
    }

    pub(in crate::conversation) fn apply(
        &mut self,
        id: &str,
        inputs: &[ParsedEvent],
        mut text: impl FnMut(&str) -> Result<String>,
    ) -> Result<(Vec<ConversationUpdate>, Vec<CaptureIssue>)> {
        let mut updates = Vec::new();
        let mut issues = Vec::new();
        for input in inputs {
            match input {
                ParsedEvent::ExchangeStarted {
                    connection_id,
                    protocol,
                    identity,
                    user_agent,
                    sdk_fingerprint,
                    retry_count,
                    ts_us,
                    ..
                } => {
                    ensure!(!self.exchanges.contains_key(id), "duplicate exchange start");
                    let protocol = match protocol.as_str() {
                        "openai" => Protocol::OpenAi,
                        "anthropic" => Protocol::Anthropic,
                        "raw" => Protocol::Raw,
                        _ => anyhow::bail!("unsupported protocol {protocol}"),
                    };
                    self.exchange_started(
                        id,
                        connection_id.clone(),
                        protocol,
                        identity.clone(),
                        RequestHeaders {
                            user_agent: user_agent.clone(),
                            sdk_fingerprint: sdk_fingerprint.clone(),
                            retry_count: *retry_count,
                        },
                        *ts_us,
                    );
                }
                ParsedEvent::RequestComplete {
                    ts_us,
                    identity,
                    request: Some(request),
                    ..
                } => {
                    ensure!(
                        self.exchanges.contains_key(id),
                        "request without exchange start"
                    );
                    self.state_session(id, identity.clone());
                    let summaries = request
                        .messages
                        .iter()
                        .filter(|message| message.is_summary())
                        .map(|message| text(&message.content_hash))
                        .collect::<Result<Vec<_>>>()?;
                    // Correlation is a conclusion about this request. Keep the received
                    // evidence unchanged for retries and ordered replay.
                    let mut effective = request.as_ref().clone();
                    updates.push(self.request(id, &mut effective, &summaries, *ts_us));
                    if let Some(correlation) = effective.correlation
                        && correlation.status == "ambiguous"
                    {
                        issues.push(CaptureIssue {
                            ts_us: *ts_us,
                            kind: IssueKind::Ambiguous,
                            stage: "correlation",
                            detail: "multiple attribution candidates",
                            candidates: correlation.candidates,
                        });
                    }
                }
                ParsedEvent::UpstreamResponded {
                    provider_request_id,
                    lb_request_id,
                    provider_receive_time,
                    ..
                } => {
                    self.upstream_responded(
                        id,
                        ResponseHeaders {
                            provider_request_id: provider_request_id.clone(),
                            lb_request_id: lb_request_id.clone(),
                            provider_receive_time: provider_receive_time.clone(),
                        },
                    );
                }
                ParsedEvent::ToolCall { call, .. } => self.call(id, call.clone()),
                ParsedEvent::ResponseBlock { ordinal, block, .. } => {
                    if let Some(exchange) = self.exchanges.get_mut(id) {
                        let previous = exchange
                            .blocks
                            .entry(*ordinal)
                            .or_insert_with(|| block.clone());
                        ensure!(previous == block, "conflicting response block {ordinal}");
                    }
                }
                ParsedEvent::ResponseComplete {
                    ts_us,
                    sections,
                    finish_reason,
                    response_id,
                    response_created,
                    served_model,
                    usage,
                    outcome,
                    ..
                } => {
                    let sections = self.take_sections(id, sections);
                    let completion = ResponseCompletion {
                        response_id: response_id.clone(),
                        created: *response_created,
                        model: served_model.clone(),
                        usage: usage.clone(),
                        clean: *outcome == ResponseOutcome::Complete,
                        finish_reason: finish_reason.clone(),
                    };
                    updates.push(self.response(id, sections, completion, *ts_us, &mut text)?);
                }
                ParsedEvent::ExchangeFinished {
                    ts_us, sections, ..
                }
                | ParsedEvent::UpstreamFailed {
                    ts_us, sections, ..
                } => {
                    let sections = self.take_sections(id, sections);
                    if !sections.is_empty() {
                        updates.push(self.response(
                            id,
                            sections,
                            ResponseCompletion::default(),
                            *ts_us,
                            &mut text,
                        )?);
                    }
                }
                ParsedEvent::RequestComplete { request: None, .. }
                | ParsedEvent::CaptureIssue { .. } => {}
            }
        }
        Ok((updates, issues))
    }

    fn take_sections(&mut self, id: &str, recorded: &[Section]) -> Vec<Section> {
        let Some(exchange) = self.exchanges.get_mut(id) else {
            return vec![];
        };
        let blocks = std::mem::take(&mut exchange.blocks);
        let mut sections: Vec<Section> = if recorded.is_empty() {
            blocks.into_values().collect()
        } else {
            recorded.to_vec()
        };
        let mut seen = std::collections::HashSet::new();
        sections.retain(
            |section| match (&section.provider_id, section.provider_index) {
                (Some(id), Some(index)) if section.kind == kind::TOOL_CALL => {
                    seen.insert((id.clone(), index, section.content_hash.clone()))
                }
                _ => true,
            },
        );
        // Ordered sections already include completed calls. A transport failure
        // may leave additional calls with no corresponding section yet.
        for call in exchange.pending.drain(..) {
            if seen.contains(&(
                call.provider_id.clone(),
                call.index,
                call.content_hash.clone(),
            )) {
                continue;
            }
            sections.push(Section {
                kind: kind::TOOL_CALL.into(),
                provider_id: Some(call.provider_id),
                provider_index: Some(call.index),
                provider_type: call.provider_type,
                content_hash: call.content_hash,
                bytes: call.bytes,
                ..Default::default()
            });
        }
        sections
    }
}
