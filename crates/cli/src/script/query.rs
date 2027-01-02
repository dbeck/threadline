//! The functions that scripts use to read committed rows and content.

use std::path::{Path, PathBuf};

use rhai::serde::to_dynamic;
use rhai::{Array, Dynamic, Engine, EvalAltResult, Map};
use serde::Serialize;
use threadline_store::browser::{BrowserStore, read_page};
use threadline_store::{read_content, turn_steps_by_id};

type Queried<T> = Result<T, Box<EvalAltResult>>;

#[derive(Clone)]
pub(super) struct ModelQuery {
    root: PathBuf,
}

impl ModelQuery {
    pub fn new(root: &Path) -> Self {
        Self {
            root: root.to_owned(),
        }
    }

    pub fn register(self, engine: &mut Engine) {
        macro_rules! register {
            ($($name:ident),*) => {$(
                let query = self.clone();
                engine.register_fn(stringify!($name), move |id: &str| query.$name(id));
            )*};
        }
        register!(
            session_turns,
            turn_steps,
            step_by_id,
            step_sections,
            section_by_id,
            turn_by_id,
            session_by_id,
            context_entries,
            content
        );
    }

    fn read<T>(&self, read: impl FnOnce(&BrowserStore<'_>) -> anyhow::Result<T>) -> Queried<T> {
        read_page(&self.root, read).map_err(error)
    }

    fn session_turns(&self, session_id: &str) -> Queried<Array> {
        let turns = self.read(|store| store.session_turns(session_id))?;
        turns.iter().map(to_dynamic).collect()
    }

    fn turn_steps(&self, turn_id: &str) -> Queried<Array> {
        let turn = turn_steps_by_id(&self.root, turn_id).map_err(error)?;
        let steps = turn.steps.into_iter().map(|step| {
            let mut map = Map::new();
            map.insert("step_id".into(), step.step_id.into());
            map.insert("seq".into(), to_dynamic(step.seq)?);
            map.insert("kind".into(), step.kind.into());
            insert_reference(&mut map, step.content_reference);
            Ok(map.into())
        });
        steps.collect()
    }

    pub fn step_by_id(&self, step_id: &str) -> Queried<Map> {
        let (step, reference) = self.read(|store| {
            let step = store.step(step_id)?;
            let reference = store.step_reference(&step)?;
            Ok((step, reference))
        })?;
        let mut map = row(&step)?;
        insert_reference(&mut map, reference);
        Ok(map)
    }

    fn step_sections(&self, step_id: &str) -> Queried<Array> {
        self.read(|store| {
            let sections = store.sections(step_id)?.into_iter().map(|section| {
                let reference = store.section_reference(&section)?;
                let mut map = Map::new();
                map.insert("section_id".into(), section.section_id.into());
                map.insert("position".into(), section.position.into());
                map.insert("kind".into(), section.kind.into());
                insert_reference(&mut map, reference);
                Ok(map.into())
            });
            sections.collect()
        })
    }

    fn section_by_id(&self, section_id: &str) -> Queried<Map> {
        row(&self.read(|store| store.section(section_id))?)
    }

    pub fn turn_by_id(&self, turn_id: &str) -> Queried<Map> {
        row(&self.read(|store| store.turn_row(turn_id))?)
    }

    pub fn session_by_id(&self, session_id: &str) -> Queried<Map> {
        let session = self.read(|store| store.session(session_id))?;
        let group = session.group.as_ref();
        let text = |value: Option<&String>| value.cloned().map_or(Dynamic::UNIT, Dynamic::from);
        Ok(Map::from([
            ("session_id".into(), session.session_id.clone().into()),
            ("started_ts_us".into(), session.started_ts_us.into()),
            ("last_ts_us".into(), session.last_ts_us.into()),
            ("harness_id".into(), text(session.harness_id.as_ref())),
            (
                "cache_retention".into(),
                text(session.cache_retention.as_ref()),
            ),
            (
                "group_session_id".into(),
                text(group.map(|group| &group.session_id)),
            ),
            (
                "group_device_id".into(),
                text(group.and_then(|group| group.device_id.as_ref())),
            ),
            (
                "group_account_uuid".into(),
                text(group.and_then(|group| group.account_uuid.as_ref())),
            ),
            ("harness_role".into(), text(group.map(|group| &group.role))),
        ]))
    }

    fn context_entries(&self, step_id: &str) -> Queried<Array> {
        let entries = self.read(|store| store.context_entries(step_id, None, i64::MAX))?;
        let entries = entries.into_iter().map(|entry| {
            Map::from([
                ("context_entry_id".into(), entry.context_entry_id.into()),
                ("step_id".into(), step_id.into()),
                ("position".into(), entry.position.into()),
                ("kind".into(), entry.kind.into()),
                ("target_id".into(), entry.target_step_id.into()),
                ("content_hash".into(), entry.content_hash.into()),
                ("provenance".into(), entry.provenance.into()),
            ])
            .into()
        });
        Ok(entries.collect())
    }

    fn content(&self, reference: &str) -> Queried<String> {
        let bytes = read_content(&self.root, reference).map_err(error)?;
        Ok(String::from_utf8_lossy(&bytes).into_owned())
    }
}

/// The recorded fields of a row under their column names.
fn row(row: &impl Serialize) -> Queried<Map> {
    Ok(to_dynamic(row)?.cast())
}

fn insert_reference(map: &mut Map, reference: Option<String>) {
    if let Some(reference) = reference {
        map.insert("content_ref".into(), reference.into());
    }
}

fn error(error: anyhow::Error) -> Box<EvalAltResult> {
    format!("{error:#}").into()
}
