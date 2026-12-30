use super::*;

impl ConversationTracker {
    pub(super) fn request(
        &mut self,
        exchange_id: &str,
        request: &mut Request,
        thread_session: Option<String>,
        summaries: &[String],
        ts_us: i64,
    ) -> ConversationUpdate {
        if self
            .exchanges
            .get(exchange_id)
            .is_some_and(|exchange| exchange.protocol == Protocol::Raw)
        {
            return ConversationUpdate::default();
        }
        let protocol = self
            .exchanges
            .get(exchange_id)
            .map(|exchange| exchange.protocol)
            .unwrap_or(Protocol::OpenAi);
        let mut update = ConversationUpdate::default();

        let stated = self
            .exchanges
            .get(exchange_id)
            .and_then(|exchange| exchange.harness_session.clone());
        let known = stated
            .map(|harness| self.session_for_harness(&harness.harness_id, ts_us))
            .or(thread_session);
        let (session_id, carried, terminated_turns, completed_session, side) = match known {
            Some(session_id) => {
                let carried = self.carried(&session_id, request);
                (session_id, carried, Vec::new(), None, None)
            }
            None => self.find_session(exchange_id, request, ts_us),
        };
        if !request
            .messages
            .iter()
            .any(|message| message.compaction_turn)
        {
            self.adoptions.remove(&session_id);
        }
        update.adopt = self.adopt_candidates(&session_id, summaries);
        update.side = side;
        update.terminated_turns = terminated_turns;
        update.completed_session = completed_session;
        let Some(session) = self.sessions.get_mut(&session_id) else {
            return update;
        };
        if session.group.is_none() {
            session.group = request.group.clone();
        }
        let session_group = session.group.clone();
        let request_headers = self
            .exchanges
            .get(exchange_id)
            .map(|exchange| exchange.request_headers.clone())
            .unwrap_or_default();
        update.session = Some(SessionRow {
            session_id: session_id.clone(),
            harness_id: self.harness_of.get(&session_id).cloned(),
            group: session_group,
            cache_retention: request.cache_retention.clone(),
            started_ts_us: session.started_ts_us,
            last_ts_us: ts_us,
        });

        // Without the earlier messages, equal text does not show that a prompt was
        // sent before. Only an unfinished turn can be waiting for a retry.
        let carried = if request.unresolved_thread
            && self
                .sessions
                .get(&session_id)
                .is_some_and(|session| session.active_turn.is_none())
        {
            request
                .conversation()
                .take(carried)
                .take_while(|message| !message.opens_turn())
                .count()
        } else {
            carried
        };

        let side_retry = self.side_retry(&session_id, request, carried);
        let carried = if side_retry.is_some() {
            request.conversation().count()
        } else {
            carried
        };

        let mut correlation = request.correlation.take();
        let conversation: Vec<&RequestMessage> = request.conversation().collect();
        let boundary = conversation
            .iter()
            .enumerate()
            .rev()
            .find(|(index, message)| *index >= carried && message.opens_turn())
            .map(|(index, _)| index);

        let history_id = match boundary {
            Some(boundary) if carried < boundary => Some(self.history_turn(&session_id, ts_us)),
            _ => None,
        };

        let (turn_id, _, terminated) = match side_retry {
            Some(turn_id) => (turn_id, TURN_SIDE.to_string(), Vec::new()),
            None => self.find_turn(exchange_id, request, carried, ts_us, &session_id),
        };
        update.terminated_turns.extend(terminated);
        let turn = self.turns.get_mut(&turn_id).expect("selected turn exists");
        update.turn = Some(turn_row(turn));
        let turn_started = turn.started_ts_us;
        let first_context = turn.context.is_none();
        let context_id = turn
            .context
            .get_or_insert_with(|| ids::context(turn_started, &turn_id))
            .clone();
        let mut next_seq = turn.next_seq;
        let mut steps = Vec::new();
        let mut sections = Vec::new();
        let mut entries = Vec::new();

        // Retried and continued requests must leave the opening context intact.
        if first_context {
            steps.push(StepRow {
                step_id: context_id.clone(),
                turn_id: Some(turn_id.clone()),
                session_id: session_id.clone(),
                seq: Some(next_seq),
                kind: kind::USER_CONTEXT.to_string(),
                direction: direction::REQUEST.to_string(),
                ts_us,
                user_agent: request_headers.user_agent.clone(),
                sdk_fingerprint: request_headers.sdk_fingerprint.clone(),
                retry_count: request_headers.retry_count,
                requested_model: request.model.clone(),
                provenance: provenance::OBSERVED.to_string(),
                ..Default::default()
            });
            next_seq += 1;
            let mut section_position = 0i64;
            for (index, system) in request.systems().enumerate() {
                sections.push(SectionRow {
                    section_id: ids::system(turn_started, &context_id, index),
                    step_id: context_id.clone(),
                    parent_id: None,
                    position: section_position,
                    kind: section::SYSTEM_PROMPT.to_string(),
                    content_hash: Some(system.content_hash.clone()),
                    bytes: Some(system.bytes),
                });
                section_position += 1;
            }
            if let Some(tools) = &request.tools {
                sections.push(SectionRow {
                    section_id: ids::tools(turn_started, &context_id),
                    step_id: context_id.clone(),
                    parent_id: None,
                    position: section_position,
                    kind: section::TOOL_DEFINITIONS.to_string(),
                    content_hash: Some(tools.clone()),
                    bytes: request.tools_bytes,
                });
                section_position += 1;
            }
            if let Some(provider_context) = &request.provider_context {
                sections.push(SectionRow {
                    section_id: ids::provider_context(turn_started, &context_id),
                    step_id: context_id.clone(),
                    parent_id: None,
                    position: section_position,
                    kind: section::PROVIDER_CONTEXT.to_string(),
                    content_hash: Some(provider_context.clone()),
                    bytes: request.provider_context_bytes,
                });
            }
        }

        let mut references = if first_context {
            self.sessions[&session_id].history.clone()
        } else {
            Vec::new()
        };

        let mut new_entries = Vec::new();
        let mut position = 0i64;
        let mut run_index = 0usize;

        let mut history_seq = history_id
            .as_ref()
            .and_then(|id| self.turns.get(id))
            .map(|turn| turn.next_seq)
            .unwrap_or(0);

        for (message_index, message) in conversation.iter().enumerate() {
            let session_step = boundary.is_some_and(|boundary| message_index < boundary);
            position += 1;
            let step_kind = message.step_kind();
            let step_provenance = provenance::OBSERVED;
            let runs = message.written_runs();
            let mut first_step: Option<String> = None;
            for run in &runs {
                let live = message_index >= carried;
                // Carried runs still occupy positions in the occurrence key.
                run_index += 1;
                if !live {
                    continue;
                }
                let run_kind = message.run_kind(run);
                let step_id = ids::request_run(
                    ts_us,
                    exchange_id,
                    position,
                    run_index,
                    run_kind,
                    &run.content_hash,
                );
                let parent = message
                    .tool_call_id
                    .as_deref()
                    .and_then(|call_id| self.call_step(protocol, &session_id, call_id));
                if parent.is_some()
                    && let Some(call_id) = &message.tool_call_id
                {
                    self.mark_call_answered(protocol, &session_id, call_id);
                } else if parent.is_none()
                    && let Some(call_id) = &message.tool_call_id
                    && let Some(targets) = self.calls.get(&(protocol, call_id.clone()))
                    && targets.len() > 1
                {
                    let mut candidates: Vec<String> = targets
                        .iter()
                        .map(|target| target.session_id.clone())
                        .collect();
                    candidates.sort_unstable();
                    candidates.dedup();
                    correlation = Some(Correlation {
                        status: "ambiguous".to_string(),
                        candidates,
                    });
                }
                let step_seq = if session_step {
                    let seq = history_seq;
                    history_seq += 1;
                    seq
                } else {
                    next_seq
                };
                steps.push(StepRow {
                    step_id: step_id.clone(),
                    turn_id: if session_step {
                        history_id.clone()
                    } else {
                        Some(turn_id.clone())
                    },
                    session_id: session_id.clone(),
                    seq: Some(step_seq),
                    kind: run_kind.to_string(),
                    direction: direction::REQUEST.to_string(),
                    parent_id: parent,
                    content_hash: Some(run.content_hash.clone()),
                    bytes: Some(run.bytes),
                    ts_us,
                    position: Some(position),
                    provider_id: run.provider_id.clone(),
                    provider_index: run.provider_index,
                    call_id: message.tool_call_id.clone(),
                    provider_type: run.provider_type.clone(),
                    user_agent: request_headers.user_agent.clone(),
                    sdk_fingerprint: request_headers.sdk_fingerprint.clone(),
                    retry_count: request_headers.retry_count,
                    requested_model: request.model.clone(),
                    provenance: step_provenance.to_string(),
                    ..Default::default()
                });
                if !session_step {
                    next_seq += 1;
                }
                if first_step.is_none() {
                    first_step = Some(step_id.clone());
                }
                if run_kind == kind::PROVIDER_TOOL_CALL
                    && let Some(provider_id) = &run.provider_id
                {
                    self.register_call(
                        protocol,
                        &session_id,
                        provider_id,
                        &step_id,
                        &run.content_hash,
                    );
                }

                if run_kind == kind::USER_MESSAGE
                    && let Some(turn) = self.turns.get_mut(&turn_id)
                    && turn.opening_hash.is_none()
                {
                    turn.opening_hash = Some(run.content_hash.clone());
                }
                if !message.side_turn {
                    new_entries.push(HistoryEntry {
                        kind: run_kind.to_string(),
                        id: step_id,
                        hash: run.content_hash.clone(),
                        is_message: true,
                    });
                }
            }

            if let Some(step_id) = &first_step
                && !matches!(message.role.as_str(), "tool" | "function")
                && step_kind != kind::COMPACTION_SUMMARY
            {
                for (block_index, block) in message.blocks.iter().enumerate() {
                    sections.push(SectionRow {
                        section_id: ids::block(
                            ts_us,
                            exchange_id,
                            position,
                            block_index,
                            &block.content_hash,
                        ),
                        step_id: step_id.clone(),
                        parent_id: None,
                        position: block_index as i64,
                        kind: block.kind.clone(),
                        content_hash: Some(block.content_hash.clone()),
                        bytes: Some(block.bytes),
                    });
                }
            }

            for call in &message.calls {
                if message_index < carried
                    || self.holds_call(&session_id, &call.content_hash)
                    || self.is_latest_call(protocol, &session_id, &call.provider_id)
                {
                    continue;
                }
                let call_id =
                    ids::request_call(ts_us, exchange_id, position, call.index, &call.content_hash);
                self.register_call(
                    protocol,
                    &session_id,
                    &call.provider_id,
                    &call_id,
                    &call.content_hash,
                );
                let step_seq = if session_step {
                    let seq = history_seq;
                    history_seq += 1;
                    seq
                } else {
                    let seq = next_seq;
                    next_seq += 1;
                    seq
                };
                steps.push(StepRow {
                    step_id: call_id.clone(),
                    turn_id: if session_step {
                        history_id.clone()
                    } else {
                        Some(turn_id.clone())
                    },
                    session_id: session_id.clone(),
                    seq: Some(step_seq),
                    kind: kind::TOOL_CALL.to_string(),
                    direction: direction::REQUEST.to_string(),
                    content_hash: Some(call.content_hash.clone()),
                    bytes: Some(call.bytes),
                    ts_us,
                    position: Some(position),
                    provider_id: Some(call.provider_id.clone()),
                    provider_index: Some(call.index),
                    provider_type: call.provider_type.clone(),
                    user_agent: request_headers.user_agent.clone(),
                    sdk_fingerprint: request_headers.sdk_fingerprint.clone(),
                    retry_count: request_headers.retry_count,
                    requested_model: request.model.clone(),
                    provenance: step_provenance.to_string(),
                    ..Default::default()
                });
                if !message.side_turn {
                    new_entries.push(HistoryEntry {
                        kind: kind::TOOL_CALL.to_string(),
                        id: call_id,
                        hash: call.content_hash.clone(),
                        is_message: false,
                    });
                }
            }
        }

        for step in &steps {
            self.steps.insert(
                step.step_id.clone(),
                (
                    step.turn_id.clone().unwrap_or_default(),
                    step.session_id.clone(),
                ),
            );
        }
        if let Some(turn) = self.turns.get_mut(&turn_id) {
            turn.next_seq = next_seq;
        }
        if let Some(history_id) = &history_id
            && let Some(turn) = self.turns.get_mut(history_id)
        {
            turn.next_seq = history_seq;
        }

        if let Some(session) = self.sessions.get_mut(&session_id) {
            session.history.extend(new_entries);
            session.last_ts_us = ts_us;
        }

        if let Some(exchange) = self.exchanges.get_mut(exchange_id) {
            exchange.session_id = session_id.clone();
            exchange.turn_id = turn_id.clone();
            exchange.thread = request
                .conversation()
                .flat_map(RequestMessage::units)
                .collect();
        }

        if first_context {
            for step in &steps {
                if step.turn_id != history_id
                    || references.iter().any(|entry| entry.id == step.step_id)
                {
                    continue;
                }
                let Some(hash) = &step.content_hash else {
                    continue;
                };
                references.push(HistoryEntry {
                    kind: step.kind.clone(),
                    id: step.step_id.clone(),
                    hash: hash.clone(),
                    is_message: step.kind != kind::TOOL_CALL,
                });
            }
            for (index, entry) in references.iter().enumerate() {
                entries.push(EntryRow {
                    context_entry_id: ids::entry(turn_started, &turn_id, index, &entry.hash),
                    step_id: context_id.clone(),
                    position: index as i64 + 1,
                    kind: entry.kind.clone(),
                    target_id: entry.id.clone(),
                    content_hash: entry.hash.clone(),
                    provenance: provenance::RECALLED.to_string(),
                });
            }
        }

        if let Some(history_id) = &history_id
            && let Some(turn) = self.turns.get(history_id)
        {
            update.history_turn = Some(turn_row(turn));
        }

        request.correlation = correlation;
        update.steps = steps;
        update.sections = sections;
        update.entries = entries;
        update
    }
}
