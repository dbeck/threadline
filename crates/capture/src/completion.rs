use threadline_store::conversation::{ParsedCapture, Section, Usage};

use crate::exchange_events::ResponseText;
use crate::fields::Fields;

/// Assembles the reply of one provider.
pub(crate) trait Completion {
    fn parse(
        &mut self,
        data: &[u8],
        streaming: bool,
        capture: &mut ParsedCapture,
        ts_us: i64,
        text: &mut ResponseText,
    ) -> Result<(), &'static str>;

    /// Stores what is still open when no more data follows.
    fn finish(
        &mut self,
        capture: &mut ParsedCapture,
        ts_us: i64,
        text: &mut ResponseText,
    ) -> Result<(), &'static str>;

    /// Returns `None` if the sections were recorded as they arrived.
    fn sections(
        &mut self,
        capture: &mut ParsedCapture,
        text: &mut ResponseText,
    ) -> Option<Vec<Section>>;

    fn usage(&mut self, capture: &mut ParsedCapture) -> Option<Usage>;

    /// Whether the provider ended the message. `done` reports `[DONE]`.
    fn ended(&self, done: bool) -> bool;

    /// Whether the message is usable when the stream ends without `[DONE]`.
    fn finished(&self) -> bool;

    fn fields(&mut self) -> &mut CompletionFields;

    fn provider_error(&self) -> bool;
}

#[derive(Default)]
pub(crate) struct CompletionFields {
    pub id: Option<String>,
    pub created: Option<i64>,
    pub model: Option<String>,
    pub finish_reason: Option<String>,
    pub provider_error: bool,
    pub usage: Vec<Fields>,
    pub extra: Vec<Fields>,
}
