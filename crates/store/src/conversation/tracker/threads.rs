use super::super::{CaptureIssue, IssueKind};
use super::*;

impl ConversationTracker {
    /// Restores the messages a thread continuation leaves out. Returns the
    /// session of the continued response, or an issue if it is not known.
    pub(super) fn find_previous_response(
        &mut self,
        exchange_id: &str,
        request: &mut Request,
        ts_us: i64,
    ) -> std::result::Result<Option<String>, CaptureIssue> {
        let Some(previous) = request
            .thread
            .as_ref()
            .filter(|thread| thread.kind == "continue")
            .and_then(|thread| thread.previous_message_id.as_ref())
        else {
            return Ok(None);
        };
        let issue = |kind, detail, candidates| CaptureIssue {
            ts_us,
            kind,
            stage: "correlation",
            detail,
            candidates,
        };
        let anchors = self.threads.get(previous).map_or(&[][..], Vec::as_slice);
        let session =
            |anchor: &ThreadAnchor| self.exchanges[&anchor.exchange_id].session_id.clone();
        let anchor = match anchors {
            [anchor] => anchor,
            [] => {
                request.unresolved_thread = true;
                return Err(issue(
                    IssueKind::Unresolved,
                    "previous thread response not recorded",
                    Vec::new(),
                ));
            }
            _ => {
                request.unresolved_thread = true;
                let mut candidates: Vec<String> = anchors.iter().map(session).collect();
                candidates.sort_unstable();
                candidates.dedup();
                return Err(issue(
                    IssueKind::Ambiguous,
                    "previous thread response recorded more than once",
                    candidates,
                ));
            }
        };
        let session_id = session(anchor);
        let continued = anchor.exchange_id.clone();
        *request = continue_request(&anchor.request, std::mem::take(request));
        if let Some(exchange) = self.exchanges.get_mut(exchange_id) {
            exchange.continued_exchange = Some(continued);
        }
        Ok(Some(session_id))
    }

    /// Saves what a continuation of this response needs. The anchor this
    /// exchange continued is no longer needed, because the provider allows
    /// each response to be continued only once.
    pub(super) fn save_anchor(
        &mut self,
        exchange_id: &str,
        response_id: &str,
        mut request: Box<Request>,
        sections: &[(Option<String>, Section)],
    ) {
        let Some(exchange) = self.exchanges.get_mut(exchange_id) else {
            return;
        };
        let Some(suffix) = assistant_messages(sections) else {
            return;
        };
        if exchange.session_id.is_empty() {
            return;
        }
        request.messages.extend(suffix);
        let previous = request
            .thread
            .as_ref()
            .and_then(|thread| thread.previous_message_id.as_ref());
        if let Some(continued) = exchange.continued_exchange.take()
            && let Some(previous) = previous
            && let Some(anchors) = self.threads.get_mut(previous)
        {
            anchors.retain(|anchor| anchor.exchange_id != continued);
            if anchors.is_empty() {
                self.threads.remove(previous);
            }
        }
        self.threads
            .entry(response_id.to_owned())
            .or_default()
            .push(ThreadAnchor {
                exchange_id: exchange_id.to_owned(),
                request,
            });
    }
}

fn continue_request(earlier: &Request, mut received: Request) -> Request {
    let mut messages = earlier.messages.clone();
    messages.append(&mut received.messages);
    let or = |new: Option<String>, old: &Option<String>| new.or_else(|| old.clone());
    Request {
        messages,
        tools: earlier.tools.clone(),
        tools_bytes: earlier.tools_bytes,
        model: or(received.model, &earlier.model),
        cache_retention: or(received.cache_retention, &earlier.cache_retention),
        params: or(received.params, &earlier.params),
        group: earlier.group.clone().or(received.group),
        unresolved_thread: false,
        ..received
    }
}

/// Builds the messages a full request would repeat, one for each content block.
fn assistant_messages(sections: &[(Option<String>, Section)]) -> Option<Vec<RequestMessage>> {
    sections
        .chunk_by(|(_, a), (_, b)| {
            a.provider_index.is_some()
                && a.provider_index == b.provider_index
                && [a, b].iter().all(|section| section.kind != kind::TOOL_CALL)
        })
        .map(assistant_message)
        .collect()
}

fn assistant_message(block: &[(Option<String>, Section)]) -> Option<RequestMessage> {
    let (name, first) = block.first()?;
    let mut message = RequestMessage {
        role: "assistant".into(),
        tool_call_id: first.call_id.clone(),
        content_hash: first.content_hash.clone(),
        bytes: first.bytes,
        ..Default::default()
    };
    if first.kind == kind::TOOL_CALL {
        message.calls.push(Call {
            provider_id: first.provider_id.clone()?,
            index: first.provider_index?,
            name: name.clone()?,
            content_hash: first.content_hash.clone(),
            bytes: first.bytes,
            provider_type: first.provider_type.clone(),
            extra_hash: first.extra_hash.clone(),
        });
        return Some(message);
    }
    message.runs = block
        .iter()
        .map(|(_, section)| Run {
            inline: section.kind == kind::INLINE_THINKING,
            content_hash: section.content_hash.clone(),
            bytes: section.bytes,
            kind: Some(section.kind.clone()),
            provider_type: section.provider_type.clone(),
            provider_id: section.provider_id.clone(),
            provider_index: section.provider_index,
            extra_hash: section.extra_hash.clone(),
        })
        .collect();
    Some(message)
}
