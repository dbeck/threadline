use super::*;

impl ConversationTracker {
    pub(super) fn session_for_harness(&mut self, harness: &str, ts_us: i64) -> String {
        if let Some(session_id) = self.harness_sessions.get(harness) {
            return session_id.clone();
        }
        let session_id = self.new_session(ts_us);
        self.harness_sessions
            .insert(harness.to_string(), session_id.clone());
        self.harness_of
            .insert(session_id.clone(), harness.to_string());
        session_id
    }

    pub(super) fn history_turn(&mut self, session_id: &str, ts_us: i64) -> String {
        let key = format!("{session_id}:history");
        if let Some(turn_id) = self.history_turns.get(&key) {
            return turn_id.clone();
        }
        let seq = self
            .sessions
            .get(session_id)
            .map(|session| session.next_turn_seq)
            .unwrap_or(0);
        if let Some(session) = self.sessions.get_mut(session_id) {
            session.next_turn_seq = seq + 1;
        }
        let turn_id = ids::history(ts_us, session_id);
        self.history_turns.insert(key, turn_id.clone());
        self.turns.insert(
            turn_id.clone(),
            Turn {
                turn_id: turn_id.clone(),
                session_id: session_id.to_string(),
                seq,
                kind: TURN_HISTORY.to_string(),
                status: turn_status::ACTIVE.to_string(),
                end_reason: None,
                started_ts_us: ts_us,
                ended_ts_us: None,
                next_seq: 0,
                history_start: self
                    .sessions
                    .get(session_id)
                    .map(|session| session.history.len())
                    .unwrap_or(0),
                opening_hash: None,
                context: None,
            },
        );
        turn_id
    }
    pub(super) fn side_retry(
        &self,
        session_id: &str,
        request: &Request,
        carried: usize,
    ) -> Option<String> {
        let side_turn = self.sessions.get(session_id)?.active_side_turn.as_ref()?;
        let live: Vec<(String, String)> = request
            .conversation()
            .skip(carried)
            .flat_map(RequestMessage::units)
            .collect();
        (!live.is_empty() && live == side_turn.prompt).then(|| side_turn.turn_id.clone())
    }

    pub(super) fn mark_side(
        &mut self,
        exchange_id: &str,
        session_id: &str,
        request: &Request,
    ) -> Option<Side> {
        if self.harness_of.contains_key(session_id) {
            return None;
        }
        let units: Vec<(String, String)> = request
            .conversation()
            .flat_map(RequestMessage::units)
            .collect();
        let (parent, _) = self.parent_exchange(session_id, &units)?;
        let parent_ts = parent.ts_us;
        let parent_turn = parent.turn_id.clone();
        let conversation_len = request.conversation().count();
        let carried = self.ordered_carried(session_id, request)?;
        if carried == conversation_len {
            return None;
        }
        let opens = request
            .conversation()
            .enumerate()
            .any(|(index, message)| index >= carried && message.opens_turn());
        let continued = |turn_id: &str| {
            self.exchanges.values().any(|exchange| {
                exchange.turn_id == turn_id
                    && !exchange.thread.is_empty()
                    && common_units(&exchange.thread, &units) == exchange.thread.len()
            })
        };
        let one_shot = |turn_id: &str| {
            self.exchanges
                .values()
                .filter(|exchange| exchange.turn_id == turn_id)
                .count()
                == 1
        };
        let side_turns: Vec<(String, i64, usize)> = self
            .turns
            .values()
            .filter(|turn| {
                turn.session_id == session_id
                    && turn.kind == TURN_WORK
                    && turn.status == turn_status::COMPLETED
                    && turn.started_ts_us > parent_ts
                    && turn.turn_id != parent_turn
                    && one_shot(&turn.turn_id)
                    && !continued(&turn.turn_id)
            })
            .map(|turn| (turn.turn_id.clone(), turn.seq, turn.history_start))
            .collect();
        let matched = side_turns.iter().map(|(_, _, start)| *start).min()?;
        let mut by_seq = side_turns.clone();
        by_seq.sort_by_key(|(_, seq, _)| *seq);
        let turn_ids: Vec<String> = by_seq
            .iter()
            .map(|(turn_id, _, _)| turn_id.clone())
            .collect();
        let active_before = self
            .turns
            .values()
            .filter(|turn| {
                turn.session_id == session_id
                    && turn.kind != TURN_HISTORY
                    && turn.kind != TURN_SIDE
                    && !turn_ids.contains(&turn.turn_id)
                    && turn.status == turn_status::ACTIVE
            })
            .max_by_key(|turn| turn.seq)
            .map(|turn| turn.turn_id.clone());
        let resumed = if active_before.is_none() && !opens {
            self.turns
                .values()
                .filter(|turn| {
                    turn.session_id == session_id
                        && turn.status == turn_status::TERMINATED
                        && turn.end_reason.as_deref() == Some(END_SUPERSEDED)
                        && turn.ended_ts_us.is_some_and(|ended| {
                            turn_ids.iter().any(|turn_id| {
                                self.turns
                                    .get(turn_id)
                                    .is_some_and(|side| side.started_ts_us == ended)
                            })
                        })
                })
                .max_by_key(|turn| turn.seq)
                .map(|turn| turn.turn_id.clone())
        } else {
            None
        };
        let history_len = self.sessions.get(session_id)?.history.len();
        let in_side_range = |index: usize| {
            side_turns.iter().any(|(_, seq, start)| {
                let end = self
                    .turns
                    .values()
                    .filter(|turn| {
                        turn.session_id == session_id
                            && turn.seq > *seq
                            && turn.history_start > *start
                    })
                    .map(|turn| turn.history_start)
                    .min()
                    .unwrap_or(history_len);
                index >= *start && index < end
            })
        };
        let session = self.sessions.get_mut(session_id)?;
        session.history = session.history[..matched]
            .iter()
            .chain(
                session.history[matched..]
                    .iter()
                    .enumerate()
                    .filter(|(index, _)| !in_side_range(matched + index))
                    .map(|(_, entry)| entry)
                    .collect::<Vec<_>>(),
            )
            .cloned()
            .collect();
        session.active_turn = active_before.or_else(|| resumed.clone());
        let mut rows = Vec::new();
        for turn_id in &turn_ids {
            if let Some(turn) = self.turns.get_mut(turn_id) {
                turn.kind = TURN_SIDE.to_string();
                rows.push(turn_row(turn));
            }
        }
        if let Some(turn_id) = resumed
            && let Some(turn) = self.turns.get_mut(&turn_id)
        {
            turn.status = turn_status::ACTIVE.to_string();
            turn.end_reason = None;
            turn.ended_ts_us = None;
            rows.push(turn_row(turn));
        }
        Some(Side {
            turns: rows,
            exchange_id: exchange_id.to_string(),
        })
    }

    pub(super) fn adopt_candidates(
        &mut self,
        session_id: &str,
        summaries: &[String],
    ) -> Option<Adopt> {
        if summaries.is_empty() || self.adoptions.is_empty() {
            return None;
        }
        let mut orphans: Vec<String> = Vec::new();
        let mut adopted: Vec<(i64, String)> = Vec::new();
        for (orphan, answers) in self.adoptions.iter() {
            if orphan == session_id
                || self.harness_of.contains_key(orphan)
                || !answers.iter().all(|(_, sections)| {
                    !sections.is_empty()
                        && sections.iter().all(|section| {
                            !section.is_empty()
                                && summaries
                                    .iter()
                                    .any(|summary| summary.contains(section.as_str()))
                        })
                })
            {
                continue;
            }
            let turns: Vec<&Turn> = self
                .turns
                .values()
                .filter(|turn| turn.session_id == *orphan)
                .collect();
            if turns.is_empty()
                || turns
                    .iter()
                    .any(|turn| turn.kind != TURN_COMPACTION || turn.status == turn_status::ACTIVE)
            {
                continue;
            }
            orphans.push(orphan.clone());
            adopted.extend(
                turns
                    .iter()
                    .map(|turn| (turn.started_ts_us, turn.turn_id.clone())),
            );
        }
        if orphans.is_empty() {
            return None;
        }
        adopted.sort();
        let earliest = adopted.first().map(|(started, _)| *started).unwrap_or(0);
        let session = self.sessions.get(session_id)?;
        let insert_at = self
            .turns
            .values()
            .filter(|turn| turn.session_id == session_id && turn.started_ts_us > earliest)
            .map(|turn| turn.seq)
            .min()
            .unwrap_or(session.next_turn_seq);
        let count = adopted.len() as i64;
        let shifts: Vec<(String, i64)> = self
            .turns
            .values()
            .filter(|turn| turn.session_id == session_id && turn.seq >= insert_at)
            .map(|turn| (turn.turn_id.clone(), turn.seq + count))
            .collect();
        let moves: Vec<(String, i64)> = adopted
            .iter()
            .enumerate()
            .map(|(index, (_, turn_id))| (turn_id.clone(), insert_at + index as i64))
            .collect();
        for (turn_id, seq) in moves.iter().chain(shifts.iter()) {
            if let Some(turn) = self.turns.get_mut(turn_id) {
                turn.seq = *seq;
            }
        }
        for (turn_id, _) in &moves {
            if let Some(turn) = self.turns.get_mut(turn_id) {
                turn.session_id = session_id.to_string();
            }
        }
        if let Some(session) = self.sessions.get_mut(session_id) {
            session.next_turn_seq += count;
        }
        for (_, (turn, step_session)) in self.steps.iter_mut() {
            if moves.iter().any(|(moved, _)| moved == turn) {
                *step_session = session_id.to_string();
            }
        }
        // A summary belongs after the adopted turns. Retire an earlier
        // history head without moving its original steps or context.
        let history_key = format!("{session_id}:history");
        if self
            .history_turns
            .get(&history_key)
            .and_then(|turn_id| self.turns.get(turn_id))
            .is_some_and(|turn| turn.seq < insert_at)
        {
            self.history_turns.remove(&history_key);
        }
        for orphan in &orphans {
            self.adoptions.remove(orphan);
            self.sessions.remove(orphan);
            self.history_turns.remove(&format!("{orphan}:history"));
        }
        for exchange in self.exchanges.values_mut() {
            if orphans.contains(&exchange.session_id) {
                exchange.session_id = session_id.to_string();
            }
        }
        Some(Adopt {
            orphans,
            to_session: session_id.to_string(),
            moves,
            shifts,
        })
    }

    pub(super) fn find_turn(
        &mut self,
        exchange_id: &str,
        request: &Request,
        carried: usize,
        ts_us: i64,
        session_id: &str,
    ) -> (String, String, Vec<TurnRow>) {
        let protocol = self
            .exchanges
            .get(exchange_id)
            .map(|exchange| exchange.protocol)
            .unwrap_or(Protocol::OpenAi);
        let conversation: Vec<&RequestMessage> = request.conversation().collect();
        if request.unresolved_thread && !conversation.iter().any(|message| message.opens_turn()) {
            let turn_id = self.history_turn(session_id, ts_us);
            return (turn_id, TURN_HISTORY.to_string(), Vec::new());
        }

        let opens = conversation
            .iter()
            .enumerate()
            .rev()
            .any(|(index, message)| index >= carried && message.opens_turn());

        if opens {
            let compaction = conversation.iter().skip(carried).any(|message| {
                message.compaction_turn
                    || message
                        .blocks
                        .iter()
                        .any(|block| block.kind == section::CONVERSATION)
            });
            let side = protocol == Protocol::Anthropic
                && conversation
                    .iter()
                    .skip(carried)
                    .any(|message| message.side_turn);
            let turn_kind = if side {
                TURN_SIDE
            } else if compaction {
                TURN_COMPACTION
            } else {
                TURN_WORK
            };
            let (turn_id, terminated) = self.new_turn(session_id, turn_kind, ts_us);
            if side && let Some(session) = self.sessions.get_mut(session_id) {
                session.active_side_turn = Some(ActiveSideTurn {
                    turn_id: turn_id.clone(),
                    prompt: conversation
                        .iter()
                        .skip(carried)
                        .filter(|message| message.side_turn)
                        .flat_map(|message| message.units())
                        .collect(),
                });
            }
            return (turn_id, turn_kind.to_string(), terminated);
        }

        // A new result continues the turn of its call. Repeated history must not
        // redirect a retry or a resumed response away from the active turn.
        let (repeated, new) = conversation.split_at(carried.min(conversation.len()));
        if let Some((turn_id, kind)) = self.answered_turn(protocol, session_id, new) {
            return (turn_id, kind, Vec::new());
        }

        if let Some(turn_id) = self
            .sessions
            .get(session_id)
            .and_then(|session| session.active_turn.clone())
        {
            let kind = self
                .turns
                .get(&turn_id)
                .map(|turn| turn.kind.clone())
                .unwrap_or_else(|| TURN_WORK.to_string());
            if kind != TURN_SIDE {
                return (turn_id, kind, Vec::new());
            }
        }

        if let Some((turn_id, kind)) = self.answered_turn(protocol, session_id, repeated) {
            return (turn_id, kind, Vec::new());
        }

        // A reused socket cannot move work across session boundaries.
        if let Some(connection) = self
            .exchanges
            .get(exchange_id)
            .and_then(|e| e.connection_id.as_ref())
            && let Some((_, turn)) = self
                .exchanges
                .values()
                .filter(|other| {
                    other.id != exchange_id
                        && other.connection_id.as_ref() == Some(connection)
                        && other.session_id == session_id
                })
                .filter_map(|other| Some((other, self.turns.get(&other.turn_id)?)))
                .filter(|(_, turn)| turn.kind != TURN_SIDE)
                .max_by_key(|(other, _)| (other.ts_us, other.start_order))
        {
            return (turn.turn_id.clone(), turn.kind.clone(), Vec::new());
        }

        let (turn_id, terminated) = self.new_turn(session_id, TURN_WORK, ts_us);
        (turn_id, TURN_WORK.to_string(), terminated)
    }

    /// The turn of the call answered by the newest result with a known call.
    fn answered_turn(
        &self,
        protocol: Protocol,
        session_id: &str,
        messages: &[&RequestMessage],
    ) -> Option<(String, String)> {
        messages.iter().rev().find_map(|message| {
            let step_id = self.call_step(protocol, session_id, message.tool_call_id.as_ref()?)?;
            self.step_turn(&step_id)
        })
    }

    fn step_turn(&self, step_id: &str) -> Option<(String, String)> {
        let (turn_id, _) = self.steps.get(step_id)?;
        if turn_id.is_empty() {
            return None;
        }
        let turn = self.turns.get(turn_id)?;
        Some((turn_id.clone(), turn.kind.clone()))
    }

    pub(super) fn new_session(&mut self, ts_us: i64) -> String {
        self.sessions_made += 1;
        let id = ids::session(ts_us, self.sessions_made);
        self.sessions.insert(
            id.clone(),
            Session {
                id: id.clone(),
                started_ts_us: ts_us,
                last_ts_us: ts_us,
                next_turn_seq: 0,
                group: None,
                active_turn: None,
                active_side_turn: None,
                history: Vec::new(),
            },
        );
        id
    }

    pub(super) fn new_turn(
        &mut self,
        session_id: &str,
        kind: &str,
        ts_us: i64,
    ) -> (String, Vec<TurnRow>) {
        let terminated =
            self.terminate_open_turns(session_id, kind != TURN_SIDE, END_SUPERSEDED, ts_us);
        let seq = self
            .sessions
            .get(session_id)
            .map(|session| session.next_turn_seq)
            .unwrap_or(0);
        let id = ids::turn(ts_us, session_id, seq);
        if let Some(session) = self.sessions.get_mut(session_id) {
            session.next_turn_seq = seq + 1;
            if kind != TURN_SIDE {
                session.active_turn = Some(id.clone());
            }
        }
        self.turns.insert(
            id.clone(),
            Turn {
                turn_id: id.clone(),
                session_id: session_id.to_string(),
                seq,
                kind: kind.to_string(),
                status: turn_status::ACTIVE.to_string(),
                end_reason: None,
                started_ts_us: ts_us,
                ended_ts_us: None,
                next_seq: 0,
                history_start: self
                    .sessions
                    .get(session_id)
                    .map(|session| session.history.len())
                    .unwrap_or(0),
                opening_hash: None,
                context: None,
            },
        );
        (id, terminated)
    }

    pub(super) fn terminate_open_turns(
        &mut self,
        session_id: &str,
        main: bool,
        reason: &str,
        ts_us: i64,
    ) -> Vec<TurnRow> {
        let Some(session) = self.sessions.get_mut(session_id) else {
            return Vec::new();
        };
        let side = session
            .active_side_turn
            .take()
            .map(|side_turn| side_turn.turn_id);
        let active = if main {
            session.active_turn.take()
        } else {
            None
        };
        let mut terminated: Vec<TurnRow> = [active, side]
            .into_iter()
            .flatten()
            .filter_map(|turn_id| {
                let turn = self.turns.get_mut(&turn_id)?;
                turn.status = turn_status::TERMINATED.to_string();
                turn.end_reason = Some(reason.to_string());
                turn.ended_ts_us = Some(ts_us);
                Some(turn_row(turn))
            })
            .collect();
        terminated.sort_by_key(|turn| turn.seq);
        terminated
    }
}
