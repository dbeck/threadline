use super::*;

impl ConversationTracker {
    // Harnesses may change the provider ID while carrying a call. Content
    // identifies a replayed call here, but never a result's parent.
    pub(super) fn holds_call(&self, session_id: &str, content_hash: &str) -> bool {
        self.sessions
            .get(session_id)
            .map(|session| {
                session
                    .history
                    .iter()
                    .any(|entry| entry.hash == content_hash && !entry.is_message)
            })
            .unwrap_or(false)
    }

    // Claude Code can shorten a command before it returns the call. Only calls
    // at the end of the history qualify, because providers can reuse an ID.
    pub(super) fn is_latest_call(
        &self,
        protocol: Protocol,
        session_id: &str,
        provider_id: &str,
    ) -> bool {
        let Some(session) = self.sessions.get(session_id) else {
            return false;
        };
        let Some(targets) = self.calls.get(&(protocol, provider_id.to_string())) else {
            return false;
        };
        session
            .history
            .iter()
            .rev()
            .take_while(|entry| !entry.is_message)
            .any(|entry| targets.iter().any(|target| target.step_id == entry.id))
    }

    pub(super) fn carried(&self, session_id: &str, request: &Request) -> usize {
        if let Some(carried) = self.ordered_carried(session_id, request) {
            return carried;
        }
        let conversation: Vec<&RequestMessage> = request.conversation().collect();
        let held: Vec<(&str, &str)> = self
            .sessions
            .get(session_id)
            .map(|session| {
                session
                    .history
                    .iter()
                    .map(|entry| (entry.kind.as_str(), entry.hash.as_str()))
                    .collect()
            })
            .unwrap_or_default();
        let mut carried = conversation
            .iter()
            .take_while(|message| self.contains_message(&held, message))
            .count();
        if carried == conversation.len()
            && self.trailing_user_follows_head(session_id, &conversation)
        {
            carried -= 1;
        }
        carried
    }

    pub(super) fn parent_exchange(
        &self,
        session_id: &str,
        units: &[(String, String)],
    ) -> Option<(&Exchange, usize)> {
        self.exchanges
            .values()
            .filter(|exchange| {
                exchange.session_id == session_id
                    && !exchange.thread.is_empty()
                    && self
                        .turns
                        .get(&exchange.turn_id)
                        .is_none_or(|turn| turn.kind != TURN_SIDE)
            })
            .map(|exchange| (exchange, common_units(&exchange.thread, units)))
            .filter(|(_, shared)| *shared > 0)
            .max_by_key(|(exchange, shared)| {
                (
                    *shared,
                    std::cmp::Reverse(exchange.thread.len() - shared),
                    exchange.ts_us,
                    exchange.start_order,
                )
            })
    }

    // Only complete messages count toward the shared prefix.
    pub(super) fn ordered_carried(&self, session_id: &str, request: &Request) -> Option<usize> {
        let messages: Vec<Vec<(String, String)>> =
            request.conversation().map(RequestMessage::units).collect();
        let units: Vec<(String, String)> = messages.iter().flatten().cloned().collect();
        let (_, shared) = self.parent_exchange(session_id, &units)?;
        let mut covered = 0;
        let mut carried = 0;
        for message in &messages {
            if message.is_empty() {
                break;
            }
            covered += message.len();
            if covered > shared {
                break;
            }
            carried += 1;
        }
        Some(carried)
    }

    fn trailing_user_follows_head(
        &self,
        session_id: &str,
        conversation: &[&RequestMessage],
    ) -> bool {
        let Some(session) = self.sessions.get(session_id) else {
            return false;
        };
        if session.active_turn.is_some()
            || conversation
                .last()
                .is_none_or(|message| !message.opens_turn())
        {
            return false;
        }
        let Some(head) = session.history.last() else {
            return false;
        };
        conversation[..conversation.len() - 1]
            .iter()
            .rev()
            .find_map(|message| {
                message
                    .written()
                    .into_iter()
                    .map(|(_, hash)| hash)
                    .chain(message.calls.iter().map(|call| call.content_hash.clone()))
                    .last()
            })
            .is_some_and(|hash| hash == head.hash)
    }

    fn request_hashes(request: &Request) -> Vec<(String, String)> {
        request
            .conversation()
            .flat_map(RequestMessage::written)
            .collect()
    }

    fn contains_message(&self, held: &[(&str, &str)], message: &RequestMessage) -> bool {
        let written = message.written();
        if written.is_empty() && message.calls.is_empty() {
            return false;
        }
        written.iter().all(|(kind, hash)| {
            held.iter().any(|(stored_kind, stored_hash)| {
                *stored_hash == hash && same_kind(stored_kind, kind)
            })
        }) && message.calls.iter().all(|call| {
            held.iter().any(|(stored_kind, hash)| {
                *stored_kind == kind::TOOL_CALL && *hash == call.content_hash.as_str()
            })
        })
    }

    pub(super) fn find_session(
        &mut self,
        exchange_id: &str,
        request: &mut Request,
        ts_us: i64,
    ) -> (String, usize, Vec<TurnRow>, Option<String>, Option<Side>) {
        let candidate = self.candidate_session(exchange_id, request);
        let protocol = self
            .exchanges
            .get(exchange_id)
            .map(|exchange| exchange.protocol)
            .unwrap_or(Protocol::OpenAi);
        let incoming = Self::request_hashes(request);

        let Some(candidate) = candidate else {
            return (self.new_session(ts_us), 0, Vec::new(), None, None);
        };

        let stored: Vec<(String, String)> = self
            .sessions
            .get(&candidate)
            .map(|session| {
                session
                    .history
                    .iter()
                    .filter(|entry| entry.is_message)
                    .map(|entry| (entry.kind.clone(), entry.hash.clone()))
                    .collect()
            })
            .unwrap_or_default();

        let mut prefix = 0usize;
        while prefix < stored.len()
            && prefix < incoming.len()
            && stored[prefix].1 == incoming[prefix].1
            && same_kind(&stored[prefix].0, &incoming[prefix].0)
        {
            prefix += 1;
        }

        let causal = request.conversation().any(|message| {
            message.tool_call_id.as_ref().is_some_and(|call_id| {
                self.calls
                    .get(&(protocol, call_id.clone()))
                    .is_some_and(|targets| {
                        targets.iter().any(|target| target.session_id == candidate)
                    })
            })
        });
        if protocol == Protocol::Anthropic
            && let Some(side) = self.mark_side(exchange_id, &candidate, request)
        {
            let carried = self.carried(&candidate, request);
            return (candidate, carried, Vec::new(), None, Some(side));
        }

        let units: Vec<(String, String)> = request
            .conversation()
            .flat_map(RequestMessage::units)
            .collect();
        let continues = self
            .parent_exchange(&candidate, &units)
            .is_some_and(|(parent, shared)| shared == parent.thread.len() || shared == units.len());
        if causal || continues {
            let carried = self.carried(&candidate, request);
            return (candidate, carried, Vec::new(), None, None);
        }

        if prefix == incoming.len() {
            let carried = self.carried(&candidate, request);
            return (candidate, carried, Vec::new(), None, None);
        }

        let same_after = stored[prefix..]
            .iter()
            .zip(&incoming[prefix..])
            .all(|(stored, incoming)| stored.1 == incoming.1 && same_kind(&stored.0, &incoming.0));
        if same_after {
            let carried = self.carried(&candidate, request);
            return (candidate, carried, Vec::new(), None, None);
        }

        let terminated = self.terminate_open_turns(&candidate, true, END_SESSION_END, ts_us);
        (
            self.new_session(ts_us),
            0,
            terminated,
            Some(candidate),
            None,
        )
    }

    pub(super) fn register_call(
        &mut self,
        protocol: Protocol,
        session_id: &str,
        provider_id: &str,
        step_id: &str,
        content_hash: &str,
    ) {
        let targets = self
            .calls
            .entry((protocol, provider_id.to_string()))
            .or_default();
        if !targets
            .iter()
            .any(|target| target.session_id == session_id && target.content_hash == content_hash)
        {
            targets.push(CallTarget {
                session_id: session_id.to_string(),
                step_id: step_id.to_string(),
                content_hash: content_hash.to_string(),
                answered: false,
            });
        }
    }

    pub(super) fn call_step(
        &self,
        protocol: Protocol,
        session_id: &str,
        provider_id: &str,
    ) -> Option<String> {
        let targets = self.calls.get(&(protocol, provider_id.to_string()))?;
        let session: Vec<&CallTarget> = targets
            .iter()
            .filter(|target| target.session_id == session_id)
            .collect();
        // Reused IDs are safe only if exactly one candidate remains unanswered.
        if session.len() == 1 {
            return Some(session[0].step_id.clone());
        }
        let mut unanswered = session.iter().filter(|target| !target.answered);
        let first = unanswered.next()?;
        if unanswered.next().is_none() {
            Some(first.step_id.clone())
        } else {
            None
        }
    }

    pub(super) fn mark_call_answered(
        &mut self,
        protocol: Protocol,
        session_id: &str,
        provider_id: &str,
    ) {
        let Some(targets) = self.calls.get_mut(&(protocol, provider_id.to_string())) else {
            return;
        };
        let mut matches = targets
            .iter_mut()
            .filter(|target| target.session_id == session_id && !target.answered);
        let Some(first) = matches.next() else {
            return;
        };
        if matches.next().is_none() {
            first.answered = true;
        }
    }

    /// The length of the longest session history that the request repeats in
    /// full, or zero if several sessions share it.
    fn known_history(&self, incoming: &[(String, String)]) -> usize {
        let mut longest = 0;
        let mut unique = false;
        for session in self.sessions.values() {
            let mut stored = session.history.iter().filter(|entry| entry.is_message);
            let mut length = 0;
            let repeated = stored.all(|entry| {
                length += 1;
                incoming
                    .get(length - 1)
                    .is_some_and(|(kind, hash)| *hash == entry.hash && same_kind(&entry.kind, kind))
            });
            if repeated && length >= longest {
                unique = length > longest;
                longest = length;
            }
        }
        if unique { longest } else { 0 }
    }

    fn candidate_session(&self, exchange_id: &str, request: &mut Request) -> Option<String> {
        let protocol = self
            .exchanges
            .get(exchange_id)
            .map(|exchange| exchange.protocol)
            .unwrap_or(Protocol::OpenAi);
        // A result inside a known history repeats that session's call, which can
        // share its ID with a call of another client.
        let mut known = self.known_history(&Self::request_hashes(request));
        let mut call_sessions: Vec<String> = request
            .conversation()
            .filter(|message| {
                let units = message.written().len();
                let repeated = units > 0 && units <= known;
                known = known.saturating_sub(units);
                !repeated
            })
            .filter_map(|message| message.tool_call_id.as_deref())
            .filter_map(|call_id| self.calls.get(&(protocol, call_id.to_string())))
            .flat_map(|targets| targets.iter().map(|target| target.session_id.clone()))
            .collect();
        call_sessions.sort_unstable();
        call_sessions.dedup();
        if call_sessions.len() == 1 {
            return Some(call_sessions[0].clone());
        }

        let connection = self.connection_session(exchange_id);
        let incoming = Self::request_hashes(request);
        let mut extensions: Vec<(&str, usize)> = Vec::new();
        let mut earlier = false;
        let mut divergent = false;
        for session in self.sessions.values() {
            let stored: Vec<(&str, &str)> = session
                .history
                .iter()
                .filter(|entry| entry.is_message)
                .map(|entry| (entry.kind.as_str(), entry.hash.as_str()))
                .collect();
            let prefix = stored
                .iter()
                .zip(&incoming)
                .take_while(|(stored, incoming)| {
                    stored.1 == incoming.1 && same_kind(stored.0, &incoming.0)
                })
                .count();
            if prefix == 0 {
                continue;
            }
            let id = session.id.as_str();
            if prefix == stored.len() && prefix < incoming.len() {
                extensions.push((id, prefix));
            }
            if connection.as_deref() == Some(id) {
                earlier |= prefix == incoming.len();
                divergent |= prefix < stored.len() && prefix < incoming.len();
            }
        }
        let Some(best) = extensions.iter().map(|(_, prefix)| *prefix).max() else {
            if earlier {
                return connection;
            }
            if divergent && matches!(protocol, Protocol::OpenAi | Protocol::Anthropic) {
                return connection;
            }
            if !call_sessions.is_empty() {
                request.correlation = Some(Correlation {
                    status: "ambiguous".to_string(),
                    candidates: call_sessions,
                });
            }
            if protocol == Protocol::Anthropic {
                let units: Vec<(String, String)> = request
                    .conversation()
                    .flat_map(RequestMessage::units)
                    .collect();
                let branches: Vec<(&str, usize)> = self
                    .exchanges
                    .values()
                    .filter(|exchange| {
                        !exchange.thread.is_empty()
                            && !self.turns.get(&exchange.turn_id).is_some_and(|turn| {
                                turn.kind == TURN_SIDE || turn.session_id != exchange.session_id
                            })
                    })
                    .filter_map(|exchange| {
                        let shared = common_units(&exchange.thread, &units);
                        (shared == exchange.thread.len() && units.len() > shared)
                            .then_some((exchange.session_id.as_str(), shared))
                    })
                    .collect();
                if let Some(best) = branches.iter().map(|(_, shared)| *shared).max() {
                    let mut sessions: Vec<&str> = branches
                        .iter()
                        .filter(|(_, shared)| *shared == best)
                        .map(|(session, _)| *session)
                        .collect();
                    sessions.sort_unstable();
                    sessions.dedup();
                    if sessions.len() == 1 {
                        return Some(sessions[0].to_string());
                    }
                    if let Some(connection) =
                        connection.filter(|id| sessions.contains(&id.as_str()))
                    {
                        return Some(connection);
                    }
                    if sessions.len() > 1 {
                        request.correlation = Some(Correlation {
                            status: "ambiguous".to_string(),
                            candidates: sessions.iter().map(|id| (*id).to_string()).collect(),
                        });
                    }
                }
            }
            return None;
        };
        let mut best: Vec<&str> = extensions
            .into_iter()
            .filter(|(_, prefix)| *prefix == best)
            .map(|(id, _)| id)
            .collect();
        best.sort_unstable();
        best.dedup();
        if best.len() == 1 {
            return Some(best[0].to_string());
        }
        if let Some(connection) = connection
            .clone()
            .filter(|connection| best.contains(&connection.as_str()))
        {
            return Some(connection);
        }
        if earlier {
            return connection;
        }
        if divergent && matches!(protocol, Protocol::OpenAi | Protocol::Anthropic) {
            return connection;
        }
        if best.len() > 1 {
            request.correlation = Some(Correlation {
                status: "ambiguous".to_string(),
                candidates: best.iter().map(|id| (*id).to_string()).collect(),
            });
        } else if !call_sessions.is_empty() {
            request.correlation = Some(Correlation {
                status: "ambiguous".to_string(),
                candidates: call_sessions,
            });
        }
        None
    }

    fn connection_session(&self, exchange_id: &str) -> Option<String> {
        let exchange = self.exchanges.get(exchange_id)?;
        let connection = exchange.connection_id.as_ref()?;
        self.exchanges
            .values()
            .filter(|other| {
                other.id != exchange_id
                    && other.connection_id.as_ref() == Some(connection)
                    && !other.session_id.is_empty()
            })
            .max_by_key(|other| (other.ts_us, other.start_order))
            .map(|other| other.session_id.clone())
    }
}
