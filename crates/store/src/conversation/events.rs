use super::rows::{ConversationUpdate, StepRow, TurnRow};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModelEventKind {
    StepCompleted,
    TurnCompleted,
    TurnTerminated,
    TurnUpdated,
    SessionCompleted,
}

impl ModelEventKind {
    pub fn name(self) -> &'static str {
        match self {
            Self::StepCompleted => "step_completed",
            Self::TurnCompleted => "turn_completed",
            Self::TurnTerminated => "turn_terminated",
            Self::TurnUpdated => "turn_updated",
            Self::SessionCompleted => "session_completed",
        }
    }
}

/// A completed model root and its position in model order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModelEvent {
    pub event_id: String,
    pub kind: ModelEventKind,
    pub session_id: String,
    pub turn_id: Option<String>,
    pub step_id: Option<String>,
    pub seq: i64,
}

impl ModelEvent {
    fn step(step: &StepRow) -> Self {
        Self {
            event_id: format!("step_completed:{}", step.step_id),
            kind: ModelEventKind::StepCompleted,
            session_id: step.session_id.clone(),
            turn_id: step.turn_id.clone(),
            step_id: Some(step.step_id.clone()),
            seq: step.seq.unwrap_or(-1),
        }
    }

    fn turn(turn: &TurnRow, terminated: bool) -> Self {
        let kind = if terminated {
            ModelEventKind::TurnTerminated
        } else {
            ModelEventKind::TurnCompleted
        };
        Self {
            event_id: format!("{}:{}", kind.name(), turn.turn_id),
            kind,
            session_id: turn.session_id.clone(),
            turn_id: Some(turn.turn_id.clone()),
            step_id: None,
            seq: turn.seq,
        }
    }

    /// Publish a retrospective turn correction without repeating its
    /// terminal event.
    fn updated(turn: &TurnRow, exchange_id: &str) -> Self {
        Self {
            event_id: format!("turn_updated:{exchange_id}:{}", turn.turn_id),
            kind: ModelEventKind::TurnUpdated,
            session_id: turn.session_id.clone(),
            turn_id: Some(turn.turn_id.clone()),
            step_id: None,
            seq: turn.seq,
        }
    }

    fn session(session_id: &str, seq: i64) -> Self {
        Self {
            event_id: format!("session_completed:{session_id}"),
            kind: ModelEventKind::SessionCompleted,
            session_id: session_id.to_string(),
            turn_id: None,
            step_id: None,
            seq,
        }
    }

    pub fn root_id(&self) -> &str {
        self.step_id
            .as_deref()
            .or(self.turn_id.as_deref())
            .unwrap_or(&self.session_id)
    }
}

impl ConversationUpdate {
    pub(super) fn events(&self, events: &mut Vec<ModelEvent>) {
        if let Some(side) = &self.side {
            events.extend(
                side.turns
                    .iter()
                    .map(|turn| ModelEvent::updated(turn, &side.exchange_id)),
            );
        }
        events.extend(
            self.terminated_turns
                .iter()
                .map(|turn| ModelEvent::turn(turn, true)),
        );
        if let Some(session) = &self.completed_session {
            events.push(ModelEvent::session(session, 0));
        }
        events.extend(self.steps.iter().map(ModelEvent::step));
        if let Some(turn) = &self.turn
            && turn.status == "completed"
        {
            events.push(ModelEvent::turn(turn, false));
        }
    }
}
