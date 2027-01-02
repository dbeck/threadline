use super::*;
use rhai::Array;

fn load(source: &str) -> Runner {
    Runner::load("test", source, ModelQuery::new(Path::new("absent"))).unwrap()
}

fn event(kind: &str) -> Dynamic {
    Map::from([("type".into(), kind.into())]).into()
}

fn state(script: &Runner) -> Map {
    script.state.clone().cast()
}

#[test]
fn state_survives_and_a_missing_handler_is_no_error() {
    let mut script = load(
        r#"
fn on_step_completed(event) {
    if !("seen" in this) { this.seen = []; }
    this.seen.push(event.type);
}
"#,
    );
    script.call("on_step_completed", &event("first")).unwrap();
    script.call("on_model_event", &event("ignored")).unwrap();
    script.call("on_step_completed", &event("second")).unwrap();
    let seen: Array = state(&script)["seen"].clone().cast();
    assert_eq!(format!("{seen:?}"), r#"["first", "second"]"#);
}

#[test]
fn errors_and_endless_loops_end_only_their_call() {
    let mut script = load(
        r#"
fn unknown(event) { missing_function(event); }
fn endless(event) { loop {} }
fn works(event) { this.works = true; }
"#,
    );
    let error = |script: &mut Runner, handler| {
        let result = script.call(handler, &event("any"));
        result.unwrap_err().to_string()
    };
    assert!(error(&mut script, "unknown").contains("missing_function"));
    assert!(error(&mut script, "endless").contains("Too many operations"));
    script.call("works", &event("any")).unwrap();
    assert!(state(&script)["works"].as_bool().unwrap());
}

#[test]
fn parse_json_returns_script_values_and_rejects_other_text() {
    let mut script = load(
        r#"
fn read(event) {
    let value = parse_json("{\"text\":\"a\",\"list\":[1,2.5,null,true]}");
    this.text = value.text;
    this.list = value.list;
    try { parse_json("{"); } catch (err) { this.error = err.to_string(); }
}
"#,
    );
    script.call("read", &event("any")).unwrap();
    let state = state(&script);
    assert_eq!(state["text"].to_string(), "a");
    let list: Array = state["list"].clone().cast();
    assert_eq!(list[0].as_int(), Ok(1));
    assert_eq!(list[1].as_float(), Ok(2.5));
    assert!(list[2].is_unit());
    assert_eq!(list[3].as_bool(), Ok(true));
    assert!(state["error"].to_string().contains("invalid JSON"));
}

#[test]
fn window_view_shortens_long_text() {
    let mut script = load(
        r#"
fn view(event) {
    let text = "";
    text.pad(1000, "x");
    this.view = window_view(text, 400);
    this.start = window_view("a\nb", -1);
}
"#,
    );
    script.call("view", &event("any")).unwrap();
    let state = state(&script);
    let part = "x".repeat(100);
    assert_eq!(
        state["view"].to_string(),
        format!("{part}...{part}...{part}")
    );
    assert_eq!(state["start"].to_string(), "a\\nb");
}

#[test]
fn an_unreadable_row_skips_only_its_event() {
    let dir = tempfile::tempdir().unwrap();
    drop(threadline_store::Store::open(dir.path()).unwrap());
    let db = rusqlite::Connection::open(dir.path().join("store.db")).unwrap();
    db.execute(
        "INSERT INTO session(session_id, started_ts_us, last_ts_us) VALUES ('kept', 1, 1)",
        [],
    )
    .unwrap();
    let mut bus = Vec::new();
    for id in ["lost", "kept"] {
        bus.push(ModelEvent {
            event_id: format!("session_completed:{id}"),
            kind: ModelEventKind::SessionCompleted,
            session_id: id.into(),
            turn_id: None,
            step_id: None,
            seq: 0,
        });
    }
    let (sender, receiver) = std::sync::mpsc::channel();
    for event in bus {
        sender.send(event).unwrap();
    }
    drop(sender);

    let path = dir.path().join("log");
    let log = std::fs::File::create(&path).unwrap();
    let subscriber = tracing_subscriber::fmt().with_ansi(false).with_writer(log);
    let source = r#"fn on_session_completed(s) { log("info", `got ${s.session_id}`); }"#;
    tracing::subscriber::with_default(subscriber.finish(), || {
        run_model_script(&receiver, "test", source, ModelQuery::new(dir.path()));
    });
    let log = std::fs::read_to_string(path).unwrap();
    let lines: Vec<_> = log.lines().collect();
    assert_eq!(lines.len(), 2, "{log}");
    assert!(lines[0].contains("WARN") && lines[0].contains("session_completed:lost"));
    assert!(lines[1].contains("got kept"));
}
