use std::collections::HashSet;
use std::sync::mpsc::{Receiver, Sender, channel};

use threadline_store::conversation::ModelEvent;

/// Sends committed model events to subscribers in this process. Every
/// subscriber has its own unbounded queue and receives an event at most once.
#[derive(Default)]
pub struct ModelEventBus {
    senders: Vec<Sender<ModelEvent>>,
    seen: HashSet<String>,
}

impl ModelEventBus {
    pub fn subscribe(&mut self) -> Receiver<ModelEvent> {
        let (sender, receiver) = channel();
        self.senders.push(sender);
        receiver
    }

    pub(crate) fn publish(&mut self, event: ModelEvent) {
        if self.senders.is_empty() || !self.seen.insert(event.event_id.clone()) {
            return;
        }
        self.senders
            .retain(|sender| sender.send(event.clone()).is_ok());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use threadline_store::conversation::ModelEventKind;

    fn event(id: &str) -> ModelEvent {
        ModelEvent {
            event_id: id.into(),
            kind: ModelEventKind::TurnCompleted,
            session_id: "s".into(),
            turn_id: Some("t".into()),
            step_id: None,
            seq: 0,
        }
    }

    fn received(receiver: &Receiver<ModelEvent>) -> Vec<String> {
        receiver.try_iter().map(|event| event.event_id).collect()
    }

    #[test]
    fn every_subscriber_gets_each_later_event_once() {
        let mut bus = ModelEventBus::default();
        let first = bus.subscribe();
        let closed = bus.subscribe();
        bus.publish(event("a"));
        drop(closed);
        let late = bus.subscribe();
        for id in ["a", "b", "b", "c"] {
            bus.publish(event(id));
        }
        assert_eq!(received(&first), ["a", "b", "c"]);
        assert_eq!(received(&late), ["b", "c"]);
    }
}
