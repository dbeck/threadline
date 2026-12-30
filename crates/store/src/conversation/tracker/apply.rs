use super::super::{CaptureIssue, IssueKind};
use super::*;

impl ConversationTracker {
    // The winning identity must travel with the request even when replay starts
    // after its headers. A body key can only fill an unstated identity.
    pub(in crate::conversation) fn resolve_identity(
        &self,
        id: &str,
        inputs: &mut [ParsedEvent],
        recorded_start: Option<ParsedEvent>,
    ) {
        let mut stated = self
            .exchanges
            .get(id)
            .and_then(|e| e.harness_session.clone());
        if let Some(ParsedEvent::ExchangeStarted { identity, .. }) = recorded_start {
            stated = identity;
        }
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
        mut interrupted: impl FnMut(&str, i64) -> Result<bool>,
        mut text: impl FnMut(&str) -> Result<String>,
    ) -> Result<(Vec<ConversationUpdate>, Vec<CaptureIssue>)> {
        let mut updates = Vec::new();
        let mut issues = Vec::new();
        let mut terminal = false;
        for input in inputs {
            if let Some(exchange) = self.exchanges.get(id)
                && exchange.last_open_input_us.is_none()
            {
                ensure!(
                    matches!(
                        input,
                        ParsedEvent::ExchangeFinished { .. }
                            | ParsedEvent::UpstreamFailed { .. }
                            | ParsedEvent::CaptureIssue { .. }
                    ),
                    "input after exchange completion"
                );
            }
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
                    let thread_session = self
                        .find_previous_response(id, &mut effective, *ts_us)
                        .unwrap_or_else(|issue| {
                            issues.push(issue);
                            None
                        });
                    updates.push(self.request(
                        id,
                        &mut effective,
                        thread_session,
                        &summaries,
                        *ts_us,
                    ));
                    if let Some(correlation) = &effective.correlation
                        && correlation.status == "ambiguous"
                    {
                        issues.push(CaptureIssue {
                            ts_us: *ts_us,
                            kind: IssueKind::Ambiguous,
                            stage: "correlation",
                            detail: "multiple attribution candidates",
                            candidates: correlation.candidates.clone(),
                        });
                    }
                    if effective.thread.is_some()
                        && let Some(exchange) = self.exchanges.get_mut(id)
                    {
                        exchange.thread_request = Some(Box::new(effective));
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
                ParsedEvent::ResponseBlock {
                    ordinal,
                    name,
                    block,
                    ..
                } => {
                    if let Some(exchange) = self.exchanges.get_mut(id) {
                        let block = (name.clone(), block.clone());
                        let previous = exchange
                            .blocks
                            .entry(*ordinal)
                            .or_insert_with(|| block.clone());
                        ensure!(*previous == block, "conflicting response block {ordinal}");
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
                    let request = self.finish_exchange(id);
                    let sections = self.take_sections(id, sections);
                    if *outcome == ResponseOutcome::Complete
                        && finish_reason.as_deref() != Some("refusal")
                        && let Some(response) = response_id.as_ref().filter(|id| !id.is_empty())
                        && let Some(request) = request
                    {
                        self.save_anchor(id, response, request, &sections);
                    }
                    let completion = ResponseCompletion {
                        response_id: response_id.clone(),
                        created: *response_created,
                        model: served_model.clone(),
                        usage: usage.clone(),
                        clean: *outcome == ResponseOutcome::Complete,
                        finish_reason: finish_reason.clone(),
                    };
                    let sections = sections.into_iter().map(|(_, section)| section).collect();
                    updates.push(self.response(id, sections, completion, *ts_us, &mut text)?);
                }
                ParsedEvent::ExchangeFinished {
                    ts_us, sections, ..
                }
                | ParsedEvent::UpstreamFailed {
                    ts_us, sections, ..
                } => {
                    terminal = true;
                    if let Some(update) = self.finish_partial(id, sections, *ts_us, &mut text)? {
                        updates.push(update);
                    }
                }
                ParsedEvent::CaptureIssue { issue_id, ts_us } => {
                    if interrupted(issue_id, *ts_us)? {
                        terminal = true;
                        if let Some(update) = self.finish_partial(id, &[], *ts_us, &mut text)? {
                            updates.push(update);
                        }
                    }
                }
                ParsedEvent::RequestComplete { request: None, .. } => {}
            }
        }
        if let Some(exchange) = self.exchanges.get_mut(id) {
            if terminal && exchange.session_id.is_empty() {
                self.exchanges.remove(id);
            } else if exchange.last_open_input_us.is_some()
                && let Some(last) = inputs.last()
            {
                // The writer appends correlation diagnostics to the end of the change.
                exchange.last_open_input_us =
                    Some(issues.last().map_or_else(|| last.ts_us(), |i| i.ts_us));
            }
        }
        Ok((updates, issues))
    }

    fn finish_exchange(&mut self, id: &str) -> Option<Box<Request>> {
        let exchange = self.exchanges.get_mut(id)?;
        exchange.last_open_input_us = None;
        exchange.thread_request.take()
    }

    fn finish_partial(
        &mut self,
        id: &str,
        recorded: &[Section],
        ts_us: i64,
        text: &mut impl FnMut(&str) -> Result<String>,
    ) -> Result<Option<ConversationUpdate>> {
        self.finish_exchange(id);
        let sections = self.take_sections(id, recorded);
        if sections.is_empty() {
            return Ok(None);
        }
        let sections = sections.into_iter().map(|(_, section)| section).collect();
        self.response(id, sections, ResponseCompletion::default(), ts_us, text)
            .map(Some)
    }

    /// Returns the response sections in order, with the recorded tool names.
    fn take_sections(&mut self, id: &str, recorded: &[Section]) -> Vec<(Option<String>, Section)> {
        let Some(exchange) = self.exchanges.get_mut(id) else {
            return vec![];
        };
        let blocks = std::mem::take(&mut exchange.blocks);
        let mut sections: Vec<_> = if recorded.is_empty() {
            blocks.into_values().collect()
        } else {
            recorded.iter().map(|s| (None, s.clone())).collect()
        };
        let mut seen = std::collections::HashSet::new();
        sections.retain(
            |(_, section)| match (&section.provider_id, section.provider_index) {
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
            sections.push((
                Some(call.name),
                Section {
                    kind: kind::TOOL_CALL.into(),
                    provider_id: Some(call.provider_id),
                    provider_index: Some(call.index),
                    provider_type: call.provider_type,
                    content_hash: call.content_hash,
                    bytes: call.bytes,
                    ..Default::default()
                },
            ));
        }
        sections
    }
}
