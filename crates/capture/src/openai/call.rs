use serde::Deserialize;
use serde_json::Value;
use threadline_store::conversation::{Call, ParsedCapture};

use crate::fields::Fields;
use crate::message::store_call;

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

    pub fn arguments(&self) -> &str {
        self.function.arguments.as_deref().unwrap_or_default()
    }

    pub fn incomplete_arguments(&self) -> bool {
        self.function.arguments.as_deref().is_none_or(|args| {
            serde_json::from_str::<serde::de::IgnoredAny>(args).is_err_and(|e| e.is_eof())
        })
    }

    /// Whether the response stopped inside the arguments. A finished call
    /// without parameters can have empty arguments.
    pub fn cut_off(&self, finished: bool) -> bool {
        let arguments = self.function.arguments.as_deref();
        let empty = arguments.is_some_and(|arguments| arguments.trim().is_empty());
        self.incomplete_arguments() && !(finished && empty)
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
        let arguments = self.function.arguments?;
        let call = store_call(
            capture,
            self.id?,
            self.function.name?,
            &arguments,
            self.provider_type,
            index,
        )?;
        Some((call, self.earlier))
    }
}
