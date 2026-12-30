use serde::Deserialize;
use serde_json::Value;
use threadline_store::canonical::call;
use threadline_store::conversation::{Call, ParsedCapture};

use crate::fields::Fields;

#[derive(Deserialize)]
pub(super) struct ToolCallDraft {
    #[serde(skip)]
    earlier: Vec<Fields>,
    index: Option<i64>,
    id: Option<String>,
    #[serde(rename = "type")]
    provider_type: Option<String>,
    #[serde(default)]
    function: Function,
    #[serde(flatten)]
    extra: Fields,
}

#[derive(Default, Deserialize)]
struct Function {
    index: Option<i64>,
    name: Option<String>,
    arguments: Option<String>,
    #[serde(flatten)]
    extra: Fields,
}

impl ToolCallDraft {
    pub fn index(&self, ordinal: usize) -> i64 {
        self.index.or(self.function.index).unwrap_or(ordinal as i64)
    }

    pub fn continues(&self, previous: &Self) -> bool {
        let Some(id) = self.id.as_deref().filter(|s| !s.is_empty()) else {
            return true;
        };
        if previous
            .id
            .as_deref()
            .is_some_and(|old| !old.is_empty() && old != id)
        {
            return false;
        }
        // Some providers repeat the ID and name with each fragment.
        self.function.name.is_none() || previous.incomplete_arguments()
    }

    pub fn append(&mut self, delta: Self) {
        if let Some(id) = delta.id.filter(|s| !s.is_empty()) {
            self.id = Some(id);
        }
        if let Some(name) = delta.function.name.filter(|s| !s.is_empty()) {
            self.function.name = Some(name);
        }
        if let Some(kind) = delta.provider_type {
            self.provider_type = Some(kind);
        }
        if let Some(arguments) = delta.function.arguments {
            self.function
                .arguments
                .get_or_insert_default()
                .push_str(&arguments);
        }
        self.save_fields();
        self.extra = delta.extra;
        self.function.extra = delta.function.extra;
    }

    pub fn incomplete_arguments(&self) -> bool {
        self.function.arguments.as_deref().is_none_or(|args| {
            serde_json::from_str::<serde::de::IgnoredAny>(args).is_err_and(|e| e.is_eof())
        })
    }

    fn save_fields(&mut self) {
        if !self.function.extra.is_empty() {
            let fields = std::mem::take(&mut self.function.extra);
            self.extra.insert("function".into(), Value::Object(fields));
        }
        if !self.extra.is_empty() {
            self.earlier.push(std::mem::take(&mut self.extra));
        }
    }

    pub fn store(mut self, capture: &mut ParsedCapture, index: i64) -> Option<(Call, Vec<Fields>)> {
        self.save_fields();
        let provider_id = self.id?;
        let name = self.function.name?;
        if provider_id.trim().is_empty() || name.trim().is_empty() || index < 0 {
            return None;
        }
        let content = call(&name, &self.function.arguments?);
        let call = Call {
            provider_id,
            name,
            index,
            provider_type: self.provider_type,
            bytes: content.len() as i64,
            content_hash: capture.add_content("call", content),
            extra_hash: None,
        };
        Some((call, self.earlier))
    }
}
