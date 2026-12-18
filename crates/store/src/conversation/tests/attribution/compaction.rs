use super::*;

pub(super) const ANSWER: &str = "## Goal\nCompact the history.";
const SUMMARY: &str = "The conversation history before this point was compacted into the following summary:\n<summary>\n## Goal\nCompact the history.\n</summary>";
const PROMPT: &str = "<conversation>\nthe older talk\n</conversation>\n\nUpdate the summary.";

pub(super) fn compaction(n: u64) -> ParsedCapture<'static> {
    let mut capture = exchange(n, "c2", None, &[("user", PROMPT)]);
    capture.content.push(("block", b"\nthe older talk"));
    let message = &mut request_of(&mut capture).messages[0];
    message.compaction_turn = true;
    message.blocks.push(Block {
        kind: "Conversation".into(),
        content_hash: blobs::hash(b"\nthe older talk"),
        bytes: 15,
        extra_hash: None,
    });
    capture
}

pub(super) fn carrying(n: u64) -> ParsedCapture<'static> {
    let mut capture = exchange(
        n,
        "c3",
        Some("harness-1"),
        &[("user", SUMMARY), ("user", "continue")],
    );
    let text = b"\n## Goal\nCompact the history.";
    capture.content.push(("block", text));
    request_of(&mut capture).messages[0].blocks.push(Block {
        kind: "Summary".into(),
        content_hash: blobs::hash(text),
        bytes: text.len() as i64,
        extra_hash: None,
    });
    capture
}

#[test]
fn adoption_preserves_ids_and_the_next_request_uses_the_current_history() -> Result<()> {
    both(|f| {
        let mut opening = exchange(
            1,
            "c1",
            Some("harness-1"),
            &[
                ("user", "the older talk"),
                ("assistant", "its answer"),
                ("user", "start"),
            ],
        );
        answer(&mut opening, "the answer");
        f.write(opening)?;
        let mut compact = compaction(2);
        answer(&mut compact, ANSWER);
        let standalone = f.write(compact)?;
        let original = inputs(f.db(), 2)?;
        let mut carry = carrying(3);
        answer(&mut carry, "ok");
        let events = f.write(carry)?;
        assert!(!kinds(&events).contains(&SessionCompleted));
        assert_ne!(standalone[0].session_id, events[0].session_id);
        assert_eq!(inputs(f.db(), 2)?, original);
        let mut next = carrying(4);
        next.content.extend([
            ("text", &b"ok"[..]),
            ("text", b"intervening"),
            ("text", b"next"),
        ]);
        request_of(&mut next).messages.extend([
            message("assistant", b"ok"),
            message("assistant", b"intervening"),
            message("user", b"next"),
        ]);
        f.write(next)?;
        let mut actual = Vec::new();
        for table in ["session", "turn", "step", "section", "context_entry"] {
            actual.push(table.to_string());
            let columns = f.rows(&format!("SELECT name FROM pragma_table_info('{table}') WHERE name!='exchange_id' ORDER BY cid"))?;
            actual.extend(f.rows(&format!(
                "SELECT {} FROM {table} ORDER BY 1",
                columns.join(",")
            ))?);
        }
        assert_eq!(
            actual,
            include_str!("../adoption.txt").lines().collect::<Vec<_>>()
        );
        assert_eq!(f.rows("SELECT DISTINCT exchange_id FROM step JOIN turn USING(turn_id) WHERE turn.kind='compaction'")?, [OTHER.to_string()]);
        Ok(())
    })
}

#[test]
fn adoption_shifts_later_turns_and_keeps_their_ids() -> Result<()> {
    both(|f| {
        let mut compact = compaction(1);
        answer(&mut compact, ANSWER);
        let original = f.write(compact)?;
        let later = f.write(exchange(2, "c", Some("harness-1"), &[("user", "start")]))?;
        f.write(carrying(3))?;
        assert_eq!(count(f.db(), "session"), 1);
        let turns = f.rows("SELECT turn_id FROM turn ORDER BY seq")?;
        assert_eq!(turns[0], original[0].turn_id.as_ref().unwrap().as_str());
        assert_eq!(turns[1], later[0].turn_id.as_ref().unwrap().as_str());
        assert_eq!(
            f.rows("SELECT DISTINCT session_id FROM step")?,
            [later[0].session_id.as_str()]
        );
        Ok(())
    })
}

#[test]
fn only_a_complete_standalone_answer_carried_verbatim_is_adoptable() -> Result<()> {
    for case in ["cut off", "mismatch", "stated", "mixed"] {
        both(|f| {
            let mut compact = compaction(1);
            if case == "stated"
                && let ParsedEvent::ExchangeStarted { identity, .. } = &mut compact.inputs[0]
            {
                *identity = Some(super::super::identity());
            }
            match case {
                "cut off" => partial(&mut compact, ANSWER),
                "mismatch" => answer(&mut compact, "unrelated"),
                _ => answer(&mut compact, ANSWER),
            }
            f.write(compact)?;
            if case == "mixed" {
                let mut work = compaction(2);
                work.content
                    .extend([("text", ANSWER.as_bytes()), ("text", b"ordinary work")]);
                request_of(&mut work).messages.extend([
                    message("assistant", ANSWER.as_bytes()),
                    message("user", b"ordinary work"),
                ]);
                f.write(work)?;
                assert_eq!(count(f.db(), "session"), 1);
            }
            f.write(carrying(3))?;
            assert_eq!(count(f.db(), "session"), 2, "{case}");
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn a_retry_replaces_a_partial_compaction_answer() -> Result<()> {
    both(|f| {
        let mut first = compaction(1);
        partial(&mut first, "discarded");
        f.write(first)?;
        let mut second = compaction(2);
        answer(&mut second, ANSWER);
        f.write(second)?;
        f.write(carrying(3))?;
        assert_eq!(count(f.db(), "session"), 1);
        assert_eq!(
            f.rows("SELECT status FROM turn WHERE kind='compaction'")?,
            ["completed"]
        );
        Ok(())
    })
}

#[test]
fn failed_adoption_restores_ownership_sequences_and_input_position() -> Result<()> {
    both(|f| {
        let mut compact = compaction(1);
        answer(&mut compact, ANSWER);
        f.write(compact)?;
        f.write(exchange(2, "c", Some("harness-1"), &[("user", "start")]))?;
        let snapshot = |f: &Fixture| {
            f.rows(
                "SELECT session.session_id,turn.seq,step.step_id,step.session_id
                FROM session JOIN turn USING(session_id) JOIN step USING(turn_id) ORDER BY step_id",
            )
        };
        let before = snapshot(f)?;
        f.db().execute_batch(
            "CREATE TEMP TRIGGER abort_move BEFORE DELETE ON session
            BEGIN SELECT RAISE(ABORT,'adoption aborted'); END",
        )?;
        let error = f.write(carrying(3)).unwrap_err();
        assert!(error.to_string().contains("adoption aborted"));
        assert_eq!(snapshot(f)?, before);
        assert_eq!(count(f.db(), "parsed_change"), 2);
        assert_eq!(count(f.db(), "session"), 2);
        assert!(f.write(carrying(3)).is_err());
        Ok(())
    })
}
