//! Runs Rhai scripts that observe what the proxy forwards and records. Each
//! script has threads of its own, and recording never waits for them.

use std::path::{Path, PathBuf};
use std::sync::mpsc::Receiver;
use std::thread;

use anyhow::{Context, Result};
use rhai::{AST, CallFnOptions, Dynamic, Engine, EvalAltResult, Map, Scope};
use threadline_capture::ModelEventBus;
use threadline_capture::events::{EventBus, ExchangeEvent};
use threadline_store::conversation::{ModelEvent, ModelEventKind};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use tracing::{debug, error, warn};
use tracing_subscriber::EnvFilter;

mod query;
mod window;

use query::ModelQuery;

pub(super) struct Script {
    name: String,
    source: String,
}

pub(super) fn read(paths: &[PathBuf]) -> Result<Vec<Script>> {
    paths
        .iter()
        .map(|path| {
            let source = std::fs::read_to_string(path)
                .with_context(|| format!("read script {}", path.display()))?;
            let name = path.file_name().unwrap_or(path.as_os_str());
            Ok(Script {
                name: name.to_string_lossy().into_owned(),
                source,
            })
        })
        .collect()
}

/// Starts the scripts on the store at `root` and returns the buses that feed
/// them. Each bus has a thread and a state of its own in every script.
pub(super) fn start(scripts: Vec<Script>, root: &Path) -> Result<(EventBus, ModelEventBus)> {
    let mut exchange_events = EventBus::default();
    let mut model_events = ModelEventBus::default();
    if scripts.is_empty() {
        return Ok((exchange_events, model_events));
    }
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into());
    tracing_subscriber::fmt().with_env_filter(filter).init();
    for Script { name, source } in scripts {
        let query = ModelQuery::new(root);
        let events = model_events.subscribe();
        spawn(format!("{name}:model"), {
            let (source, query) = (source.clone(), query.clone());
            move |name| run_model_script(&events, name, &source, query)
        })?;
        let events = exchange_events.subscribe();
        spawn(name, move |name| run_script(&events, name, &source, query))?;
    }
    Ok((exchange_events, model_events))
}

fn spawn(name: String, run: impl FnOnce(&str) + Send + 'static) -> Result<()> {
    thread::Builder::new()
        .name(format!("script-{name}"))
        .spawn(move || run(&name))
        .context("start script thread")?;
    Ok(())
}

fn run_script(events: &Receiver<ExchangeEvent>, name: &str, source: &str, query: ModelQuery) {
    let mut script = match Runner::load(name, source, query) {
        Ok(script) => script,
        Err(err) => {
            error!(script = name, %err, "script failed to load");
            return;
        }
    };
    for event in events {
        let payload = match exchange_payload(&event) {
            Ok(payload) => payload,
            Err(err) => {
                warn!(script = name, error = %err, "event could not be read");
                continue;
            }
        };
        let kind = payload["type"].to_string();
        let payload = payload.into();
        for handler in [&format!("on_{kind}"), "on_event"] {
            if let Err(err) = script.call(handler, &payload) {
                warn!(script = name, handler, error = %err, "script error");
            }
        }
    }
}

fn exchange_payload(event: &ExchangeEvent) -> Result<Map, Box<EvalAltResult>> {
    let mut map: Map = rhai::serde::to_dynamic(event)?.cast();
    let time = OffsetDateTime::from(event.emitted_at);
    let text = time.format(&Rfc3339).map_err(|err| err.to_string())?;
    map.insert("emitted_at".into(), text.into());
    let ms = time.unix_timestamp_nanos() / 1_000_000;
    map.insert("emitted_at_ms".into(), Dynamic::from(ms as i64));
    Ok(map)
}

fn run_model_script(events: &Receiver<ModelEvent>, name: &str, source: &str, query: ModelQuery) {
    let mut script = match Runner::load(name, source, query.clone()) {
        Ok(script) => script,
        Err(err) => {
            error!(script = name, %err, "model script failed to load");
            return;
        }
    };
    for event in events {
        let payload = match model_payload(&query, &event) {
            Ok(payload) => payload,
            Err(err) => {
                warn!(script = name, event = event.event_id, error = %err, "model event root could not be read");
                continue;
            }
        };
        for handler in [&format!("on_{}", event.kind.name()), "on_model_event"] {
            if let Err(err) = script.call(handler, &payload) {
                warn!(script = name, event = event.event_id, handler, error = %err, "model handler error");
            }
        }
    }
}

/// The recorded row of the event's step, turn or session.
fn model_payload(query: &ModelQuery, event: &ModelEvent) -> Result<Dynamic, Box<EvalAltResult>> {
    let id = event.root_id();
    let mut map = match event.kind {
        ModelEventKind::StepCompleted => query.step_by_id(id)?,
        ModelEventKind::TurnCompleted
        | ModelEventKind::TurnTerminated
        | ModelEventKind::TurnUpdated => query.turn_by_id(id)?,
        ModelEventKind::SessionCompleted => query.session_by_id(id)?,
    };
    map.insert("type".into(), event.kind.name().into());
    map.insert("event_id".into(), event.event_id.clone().into());
    Ok(map.into())
}

/// A loaded script with its state, which its handlers see as `this`.
struct Runner {
    name: String,
    engine: Engine,
    ast: AST,
    scope: Scope<'static>,
    state: Dynamic,
}

impl Runner {
    fn load(name: &str, source: &str, query: ModelQuery) -> Result<Self, Box<EvalAltResult>> {
        let mut engine = Engine::new();
        // Turn a runaway script into an error instead of a stalled thread.
        engine.set_max_operations(1_000_000);
        engine.set_max_call_levels(32);
        engine.set_max_expr_depths(64, 128);
        engine.set_max_string_size(16 * 1024 * 1024);
        engine.set_max_map_size(100_000);
        engine.set_max_array_size(100_000);
        register_host_functions(&mut engine, name);
        query.register(&mut engine);
        let ast = engine.compile(source)?;
        engine.run_ast(&ast)?;
        Ok(Self {
            name: name.to_owned(),
            engine,
            ast,
            scope: Scope::new(),
            state: Map::new().into(),
        })
    }

    /// Calls a handler with an event. A script defines only the handlers it needs.
    fn call(&mut self, handler: &str, event: &Dynamic) -> Result<(), Box<EvalAltResult>> {
        let options = CallFnOptions::new()
            .eval_ast(false)
            .bind_this_ptr(&mut self.state);
        let result = self.engine.call_fn_with_options::<Dynamic>(
            options,
            &mut self.scope,
            &self.ast,
            handler,
            (event.clone(),),
        );
        match result {
            Err(err) if is_missing_handler(&err) => {
                debug!(script = self.name, handler, "handler not defined");
                Ok(())
            }
            result => result.map(|_| ()),
        }
    }
}

/// An unknown function that the script itself calls has a position.
fn is_missing_handler(err: &EvalAltResult) -> bool {
    matches!(err, EvalAltResult::ErrorFunctionNotFound(..)) && err.position().is_none()
}

fn register_host_functions(engine: &mut Engine, script: &str) {
    let script = script.to_owned();
    engine.register_fn("log", move |level: &str, message: &str| {
        match level.to_ascii_lowercase().as_str() {
            "trace" => tracing::trace!(script, "{message}"),
            "debug" => tracing::debug!(script, "{message}"),
            "info" => tracing::info!(script, "{message}"),
            "warn" => tracing::warn!(script, "{message}"),
            "error" => tracing::error!(script, "{message}"),
            other => tracing::info!(script, level = other, "{message}"),
        }
    });
    engine.register_fn("window_view", |text: &str, cursor: i64| {
        window::render(text, usize::try_from(cursor).unwrap_or(0))
    });
    engine.register_fn("parse_json", |text: &str| {
        let value: serde_json::Value =
            serde_json::from_str(text).map_err(|err| format!("invalid JSON: {err}"))?;
        rhai::serde::to_dynamic(value)
    });
}

#[cfg(test)]
mod tests;
