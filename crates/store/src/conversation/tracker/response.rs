use super::*;

impl ConversationTracker {
    pub(super) fn response(
        &mut self,
        exchange_id: &str,
        sections: Vec<Section>,
        completion: ResponseCompletion,
        ts_us: i64,
        text: &mut impl FnMut(&str) -> Result<String>,
    ) -> Result<ConversationUpdate> {
        let ResponseCompletion {
            response_id,
            created,
            model,
            usage,
            clean,
            finish_reason,
        } = completion;
        let mut update = ConversationUpdate::default();
        let Some(exchange) = self.exchanges.get(exchange_id) else {
            return Ok(update);
        };
        let session_id = exchange.session_id.clone();
        let turn_id = exchange.turn_id.clone();
        let protocol = exchange.protocol;
        let calls_made = sections
            .iter()
            .any(|s| matches!(s.kind.as_str(), kind::TOOL_CALL | kind::PROVIDER_TOOL_CALL));
        let response_headers = exchange.response_headers.clone();

        let Some(turn) = self.turns.get(&turn_id) else {
            return Ok(update);
        };
        let side_response = turn.kind == TURN_SIDE;
        let mut next_seq = turn.next_seq;

        let mut steps = Vec::new();
        let mut new_entries = Vec::new();

        for (index, section) in sections.iter().enumerate() {
            if !matches!(
                section.kind.as_str(),
                kind::TOOL_CALL | kind::PROVIDER_TOOL_CALL
            ) {
                continue;
            }
            let Some(provider_id) = &section.provider_id else {
                continue;
            };
            let step_id = ids::response(
                ts_us,
                exchange_id,
                index,
                &section.kind,
                &section.content_hash,
            );
            self.register_call(
                protocol,
                &session_id,
                provider_id,
                &step_id,
                &section.content_hash,
            );
        }

        let keeps_answer = clean
            && self
                .turns
                .get(&turn_id)
                .is_some_and(|turn| turn.kind == TURN_COMPACTION)
            && !self.harness_of.contains_key(&session_id)
            && self
                .turns
                .values()
                .filter(|turn| turn.session_id == session_id)
                .all(|turn| {
                    turn.kind == TURN_COMPACTION
                        && (turn.turn_id == turn_id || turn.status != turn_status::ACTIVE)
                });
        let mut answer = Vec::new();

        for (index, section) in sections.iter().enumerate() {
            let step_id = ids::response(
                ts_us,
                exchange_id,
                index,
                &section.kind,
                &section.content_hash,
            );
            let compaction_answer = self
                .turns
                .get(&turn_id)
                .is_some_and(|turn| turn.kind == TURN_COMPACTION)
                && section.kind == kind::PROSE;
            let step_kind = if compaction_answer {
                kind::COMPACTION_SUMMARY
            } else {
                section.kind.as_str()
            };
            if compaction_answer && keeps_answer {
                answer.push(text(&section.content_hash)?);
            }
            steps.push(StepRow {
                step_id: step_id.clone(),
                turn_id: Some(turn_id.clone()),
                session_id: session_id.clone(),
                seq: Some(next_seq),
                kind: step_kind.to_string(),
                direction: direction::RESPONSE.to_string(),
                parent_id: section
                    .call_id
                    .as_deref()
                    .and_then(|call_id| self.call_step(protocol, &session_id, call_id)),
                content_hash: Some(section.content_hash.clone()),
                bytes: Some(section.bytes),
                ts_us,
                position: Some(index as i64),
                provider_id: section.provider_id.clone(),
                provider_index: section.provider_index,
                call_id: section.call_id.clone(),
                finish_reason: finish_reason.clone(),
                response_id: response_id.clone(),
                response_created: created,
                served_model: model.clone(),
                prompt_tokens: usage.as_ref().and_then(|usage| usage.prompt_tokens),
                completion_tokens: usage.as_ref().and_then(|usage| usage.completion_tokens),
                total_tokens: usage.as_ref().and_then(|usage| usage.total_tokens),
                reasoning_tokens: usage.as_ref().and_then(|usage| usage.reasoning_tokens),
                cached_tokens: usage.as_ref().and_then(|usage| usage.cached_tokens),
                cache_write_tokens: usage.as_ref().and_then(|usage| usage.cache_write_tokens),
                cache_write_5m_tokens: usage.as_ref().and_then(|usage| usage.cache_write_5m_tokens),
                cache_write_1h_tokens: usage.as_ref().and_then(|usage| usage.cache_write_1h_tokens),
                provider_type: section.provider_type.clone(),
                provider_request_id: response_headers.provider_request_id.clone(),
                lb_request_id: response_headers.lb_request_id.clone(),
                provider_receive_time: response_headers.provider_receive_time.clone(),
                provenance: provenance::OBSERVED.to_string(),
                ..Default::default()
            });
            next_seq += 1;
            // Inline thinking is part of the assistant message. Separate
            // reasoning fields are observable but absent from carried history.
            if section.kind != kind::THINKING || section.provider_type.is_some() {
                new_entries.push(HistoryEntry {
                    kind: step_kind.to_string(),
                    id: step_id,
                    hash: section.content_hash.clone(),
                    is_message: !matches!(
                        section.kind.as_str(),
                        kind::TOOL_CALL | kind::PROVIDER_TOOL_CALL
                    ),
                });
            }
        }
        if !answer.is_empty() {
            let answers = self.adoptions.entry(session_id.clone()).or_default();
            answers.retain(|(turn, _)| turn != &turn_id);
            answers.push((turn_id.clone(), answer));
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
        if let Some(exchange) = self.exchanges.get_mut(exchange_id) {
            exchange.thread.extend(
                new_entries
                    .iter()
                    .map(|entry| (entry.kind.clone(), entry.hash.clone())),
            );
        }
        if let Some(session) = self.sessions.get_mut(&session_id)
            && !side_response
        {
            session.history.extend(new_entries);
        }
        let mut completed = false;
        if let Some(turn) = self.turns.get_mut(&turn_id) {
            turn.next_seq = next_seq;
            let ends = clean
                && match &finish_reason {
                    Some(reason) => {
                        !matches!(reason.as_str(), "tool_calls" | "tool_use" | "pause_turn")
                    }
                    None => !calls_made,
                };
            if ends {
                turn.status = turn_status::COMPLETED.to_string();
                turn.end_reason = finish_reason.clone();
                turn.ended_ts_us = Some(ts_us);
                completed = true;
            }
            update.turn = Some(turn_row(turn));
        }
        if completed && let Some(session) = self.sessions.get_mut(&session_id) {
            if session.active_turn.as_deref() == Some(turn_id.as_str()) {
                session.active_turn = None;
            }
            if session
                .active_side_turn
                .as_ref()
                .is_some_and(|side_turn| side_turn.turn_id == turn_id)
            {
                session.active_side_turn = None;
            }
        }
        update.steps = steps;
        Ok(update)
    }
}
