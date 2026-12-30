use super::compaction::{ANSWER, carrying, compaction};
use super::*;

/// Makes the request part of a thread and gives the response an ID.
pub(super) fn thread(capture: &mut ParsedCapture, previous: Option<&str>, response: &str) {
    request_of(capture).thread = Some(ThreadRef {
        kind: if previous.is_some() {
            "continue"
        } else {
            "create"
        }
        .into(),
        previous_message_id: previous.map(String::from),
        ..Default::default()
    });
    if let Some(ParsedEvent::ResponseComplete { response_id, .. }) = capture.inputs.last_mut() {
        *response_id = Some(response.into());
    }
}

pub(super) fn answered(
    n: u64,
    harness: Option<&str>,
    messages: &[(&str, &str)],
    previous: Option<&str>,
) -> ParsedCapture {
    let mut capture = exchange(n, "c", harness, messages);
    answer(&mut capture, "answer");
    thread(&mut capture, previous, &format!("m{n}"));
    capture
}

/// Moves the response of an answered exchange into a capture of its own.
pub(super) fn split_response(capture: &mut ParsedCapture) -> ParsedCapture {
    let mut finish = ParsedCapture::new(capture.exchange_id, 1);
    let response = capture.inputs.pop().unwrap();
    let ParsedEvent::ResponseComplete { sections, .. } = &response else {
        unreachable!()
    };
    for section in sections {
        let hash = &section.content_hash;
        let content = capture.content.remove(hash).unwrap();
        finish.content.insert(hash.clone(), content);
    }
    finish.inputs.push(response);
    finish
}

fn threads(writer: &ConversationStore) -> Result<Value> {
    Ok(serde_json::to_value(&writer.tracker)?["threads"].take())
}

fn anchors(f: &Fixture, response: &str) -> Result<Vec<String>> {
    let threads = threads(&f.writer)?;
    let anchors = threads[response].as_array().into_iter().flatten();
    Ok(anchors
        .map(|anchor| anchor["exchange_id"].as_str().unwrap().to_owned())
        .collect())
}

#[test]
fn a_continued_response_drops_only_its_own_anchor() -> Result<()> {
    both(|f| {
        let mut first = answered(1, None, &[("user", "one")], None);
        thread(&mut first, None, "shared");
        let first_id = first.exchange_id.to_string();
        f.write(first)?;

        let mut next = answered(2, None, &[("user", "two")], Some("shared"));
        let next_id = next.exchange_id;
        let finish = split_response(&mut next);
        f.write(next)?;
        assert_eq!(anchors(f, "shared")?, [first_id.as_str()]);

        // Another conversation reports the same ID before the first continues.
        let mut other = answered(3, None, &[("user", "three")], None);
        thread(&mut other, None, "shared");
        let other_id = other.exchange_id.to_string();
        f.write(other)?;
        assert_eq!(
            anchors(f, "shared")?,
            [first_id.as_str(), other_id.as_str()]
        );
        f.writer.apply(finish, None)?;
        assert_eq!(anchors(f, "shared")?, [other_id.as_str()]);
        assert_eq!(anchors(f, "m2")?, [next_id.to_string()]);
        Ok(())
    })
}

#[test]
fn only_complete_thread_responses_can_be_continued() -> Result<()> {
    for case in [
        "refusal",
        "no id",
        "incomplete",
        "error",
        "no thread",
        "cut off",
    ] {
        both(|f| {
            f.write(answered(1, None, &[("user", "one")], None))?;
            let mut next = answered(2, None, &[("user", "two")], Some("m1"));
            if case == "no thread" {
                request_of(&mut next).thread = None;
            }
            if case == "cut off" {
                next.inputs.pop();
                partial(&mut next, "answer");
            } else if let Some(ParsedEvent::ResponseComplete {
                finish_reason,
                response_id,
                outcome,
                ..
            }) = next.inputs.last_mut()
            {
                match case {
                    "refusal" => *finish_reason = Some("refusal".into()),
                    "no id" => *response_id = Some(String::new()),
                    "incomplete" => *outcome = ResponseOutcome::Incomplete,
                    "error" => *outcome = ResponseOutcome::ProviderError,
                    _ => {}
                }
            }
            f.write(next)?;
            assert_eq!(anchors(f, "m1")?.len(), 1, "{case}");
            assert_eq!(threads(&f.writer)?.as_object().unwrap().len(), 1, "{case}");
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn a_continued_response_is_found_in_the_session_that_adopted_it() -> Result<()> {
    both(|f| {
        let mut compact = compaction(1);
        answer(&mut compact, ANSWER);
        thread(&mut compact, None, "summary");
        let standalone = f.write(compact)?;
        let adopted = f.write(carrying(2))?;
        assert_ne!(standalone[0].session_id, adopted[0].session_id);
        let next = f.write(answered(3, None, &[("user", "next")], Some("summary")))?;
        assert_eq!(next[0].session_id, adopted[0].session_id);
        assert_eq!(count(f.db(), "session"), 1);
        assert_eq!(count(f.db(), "capture_issue"), 0);
        Ok(())
    })
}

#[test]
fn an_unknown_response_and_ambiguous_history_are_separate_issues() -> Result<()> {
    both(|f| {
        for (n, harness) in [(1, "left"), (2, "right")] {
            let mut capture = exchange(n, "c", Some(harness), &[("user", "ask")]);
            tools::invoke(&mut capture, "call", 0, "read\n{}");
            complete(&mut capture, vec![], Some("tool_calls"));
            f.write(capture)?;
        }
        let make = || {
            let mut next = exchange(3, "other", None, &[]);
            tools::result(&mut next, "call", "ok");
            thread(&mut next, Some("missing"), "");
            next
        };
        f.write(make())?;
        assert_eq!(
            f.rows("SELECT kind FROM capture_issue ORDER BY rowid")?,
            ["unresolved", "ambiguous"]
        );
        assert!(f.write(make())?.is_empty());
        assert_eq!(count(f.db(), "capture_issue"), 2);
        Ok(())
    })
}

#[test]
fn a_long_thread_keeps_one_anchor() -> Result<()> {
    let dir = tempdir()?;
    let mut writer = ConversationStore::open(dir.path())?;
    for n in 1..=400 {
        let previous = (n > 1).then(|| format!("m{}", n - 1));
        let prompt = format!("prompt {n}");
        let capture = answered(n, None, &[("user", &prompt)], previous.as_deref());
        writer.apply(capture, None)?;
    }
    let threads = threads(&writer)?;
    assert_eq!(threads.as_object().unwrap().len(), 1);
    let anchors = threads["m400"].as_array().unwrap();
    assert_eq!(anchors.len(), 1);
    assert_eq!(
        anchors[0]["request"]["messages"].as_array().unwrap().len(),
        800
    );
    assert_eq!(count(&writer.store.db, "session"), 1);
    assert_eq!(count(&writer.store.db, "turn"), 400);
    Ok(())
}

#[test]
fn a_continued_request_keeps_the_tools_and_missing_settings() -> Result<()> {
    both(|f| {
        let group = |id: &str| {
            Some(SessionGroup {
                session_id: id.into(),
                device_id: None,
                account_uuid: None,
                role: "agent".into(),
            })
        };
        let mut first = answered(1, None, &[("system", "rules"), ("user", "one")], None);
        let tools = first.add_content("tools", b"[]");
        let params = first.add_content("params", b"{}");
        let request = request_of(&mut first);
        request.tools = Some(tools.clone());
        request.tools_bytes = Some(2);
        request.params = Some(params);
        request.cache_retention = Some("1h".into());
        request.group = group("first");
        f.write(first)?;
        let mut next = answered(2, None, &[("user", "two")], Some("m1"));
        let changed = next.add_content("params", b"{\"a\":1}");
        let request = request_of(&mut next);
        request.model = None;
        request.params = Some(changed.clone());
        request.group = group("next");
        f.write(next)?;

        let threads = threads(&f.writer)?;
        let request: Request = serde_json::from_value(threads["m2"][0]["request"].clone())?;
        assert_eq!(request.model.as_deref(), Some("m"));
        assert_eq!((request.tools, request.tools_bytes), (Some(tools), Some(2)));
        assert_eq!(request.params, Some(changed));
        assert_eq!(request.cache_retention.as_deref(), Some("1h"));
        assert_eq!(request.group, group("first"));
        assert_eq!(request.thread.unwrap().kind, "continue");
        let roles: Vec<_> = request.messages.iter().map(|m| m.role.as_str()).collect();
        assert_eq!(roles, ["system", "user", "assistant", "user", "assistant"]);
        Ok(())
    })
}

#[test]
fn identical_calls_keep_their_own_names_and_identities() -> Result<()> {
    for named in [[true, true], [true, false], [false, true]] {
        both(|f| {
            f.write(answered(1, None, &[("user", "one")], None))?;
            let mut next = exchange(2, "c", None, &[("user", "two")]);
            let hash = next.add_content("call", "read\n{}");
            for (index, named) in named.into_iter().enumerate() {
                next.inputs.push(ParsedEvent::ResponseBlock {
                    ts_us: T,
                    ordinal: index,
                    name: named.then(|| "read".into()),
                    block: Section {
                        kind: "ToolCall".into(),
                        content_hash: hash.clone(),
                        bytes: 7,
                        provider_id: Some(format!("call_{index}")),
                        provider_index: Some(index as i64),
                        ..Default::default()
                    },
                });
            }
            complete(&mut next, vec![], Some("tool_use"));
            thread(&mut next, Some("m1"), "m2");
            f.write(next)?;
            if named != [true, true] {
                assert_eq!(anchors(f, "m1")?.len(), 1, "{named:?}");
                assert!(anchors(f, "m2")?.is_empty(), "{named:?}");
                return Ok(());
            }
            assert!(anchors(f, "m1")?.is_empty());
            let anchor = threads(&f.writer)?["m2"][0]["request"].take();
            let request: Request = serde_json::from_value(anchor)?;
            let calls: Vec<_> = request
                .messages
                .iter()
                .flat_map(|message| &message.calls)
                .map(|call| (call.provider_id.as_str(), call.index, call.name.as_str()))
                .collect();
            assert_eq!(calls, [("call_0", 0, "read"), ("call_1", 1, "read")]);
            Ok(())
        })?;
    }
    Ok(())
}
