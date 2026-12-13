use super::*;
use serde_json::Value;

#[test]
fn snapshots_pair_committed_progress_with_the_same_trace_prefix() -> ScenarioResult {
    let mut run = ScenarioRun::new()?;
    let initial = run.snapshot()?;
    assert_eq!(initial.trace_cursor, 0);
    assert_eq!(initial.relay.members, ["alice"]);
    assert_eq!(initial.actors[0].applied_epoch, Some(0));
    assert_eq!(initial.actors[1].applied_epoch, None);
    assert_eq!(initial.authenticator_agreement, Some(true));

    let mut cursor = initial.trace_cursor;
    for tick in 1..=14 {
        let status = run.step()?;
        let snapshot = run.snapshot()?;
        assert_eq!(snapshot, run.snapshot()?);
        assert_eq!(snapshot.run_id, initial.run_id);
        assert_eq!(snapshot.tick, tick);
        assert_eq!(snapshot.status, status);
        let page = run.events(cursor, 100)?;
        assert!(!page.has_more);
        assert!(!page.events.is_empty());
        assert!(
            page.events
                .iter()
                .all(|e| e.tick == tick && e.event_id > cursor)
        );
        assert_eq!(page.next_after, snapshot.trace_cursor);
        assert_eq!(
            page.events.last().unwrap().relay_epoch,
            snapshot.relay.epoch
        );
        cursor = snapshot.trace_cursor;
        for actor in &snapshot.actors {
            assert!(actor.acknowledged_through <= actor.applied_through);
            assert!(actor.applied_through <= actor.queued_through);
            assert_eq!(
                actor.outstanding,
                actor.queued_through - actor.acknowledged_through
            );
        }
        let [alice, bob, charlie] = snapshot.actors.as_slice() else {
            panic!("missing device")
        };
        match tick {
            3 => {
                assert_eq!((snapshot.relay.epoch, snapshot.relay.sequence), (2, 3));
                assert_eq!(alice.applied_epoch, Some(1));
                assert_eq!(
                    alice.pending_commit_id.as_deref(),
                    Some("first-add-charlie")
                );
                assert_eq!(bob.pending_commit_id.as_deref(), Some("bob-update"));
                assert_eq!(bob.link.fault, Some("drop_ack"));
                assert_eq!(snapshot.authenticator_agreement, None);
            }
            4 => {
                assert_eq!((bob.applied_through, bob.acknowledged_through), (3, 2));
                assert_eq!(bob.outstanding, 1);
                assert!(page.events.iter().any(|event| event.kind == "fault"
                    && event.actor.as_deref() == Some("bob")
                    && event.fault.as_deref() == Some("drop_ack")));
                assert_eq!(snapshot.authenticator_agreement, Some(true));
                assert!(alice.pending_commit_id.is_none() && bob.pending_commit_id.is_none());
            }
            9 => {
                assert_eq!(snapshot.relay.members, ["alice", "bob", "charlie"]);
                assert_eq!(charlie.outstanding, 2);
                assert!(!charlie.joined);
                assert_eq!(snapshot.authenticator_agreement, None);
                let blocked = page.events.iter().find(|e| e.kind == "blocked").unwrap();
                assert_eq!(
                    (blocked.position, blocked.expected_position),
                    (Some(2), Some(1))
                );
                assert_eq!(blocked.message_kind.as_deref(), Some("application"));
            }
            12 => {
                assert_eq!(snapshot.relay.members, ["alice", "bob"]);
                assert_eq!(charlie.applied_epoch, Some(3));
                assert!(!charlie.link.online && !charlie.link.paused);
                assert_eq!(snapshot.authenticator_agreement, None);
            }
            14 => {
                assert_eq!((snapshot.relay.epoch, snapshot.relay.sequence), (4, 8));
                assert_eq!(snapshot.authenticator_agreement, Some(true));
                assert_eq!(charlie.applied_epoch, None);
                assert_eq!((charlie.applied_through, charlie.outstanding), (3, 0));
                assert_eq!(page.events.last().unwrap().kind, "completed");
            }
            _ => {}
        }
    }
    Ok(())
}

#[test]
fn pages_are_bounded_exclusive_and_stable_at_the_tail() -> ScenarioResult {
    let mut run = ScenarioRun::new()?;
    assert!(run.events(0, 0).is_err());
    assert_eq!(run.events(u64::MAX, 1)?.next_after, u64::MAX);
    let empty = run.events(0, 1)?;
    assert!(empty.events.is_empty() && !empty.has_more);
    assert_eq!(empty.next_after, 0);
    for _ in 0..51 {
        run.pause_link(Bob)?;
        run.pause_link(Bob)?;
        run.resume_link(Bob)?;
    }
    let first = run.events(0, usize::MAX)?;
    assert_eq!(first.events.len(), 100);
    assert!(first.has_more);
    assert_eq!(first.next_after, 100);
    let tail = run.events(first.next_after, 2)?;
    assert_eq!(tail.events.len(), 2);
    assert!(!tail.has_more);
    assert_eq!(tail.events[0].event_id, 101);
    assert_eq!(tail.events[1].kind, "link_resumed");
    assert_eq!(tail.next_after, run.snapshot()?.trace_cursor);
    let mut expected = first.events;
    expected.extend(tail.events);
    let mut seen = Vec::new();
    let mut cursor = 0;
    loop {
        let page = run.events(cursor, 7)?;
        assert!(page.events.len() <= 7 && page.next_after > cursor);
        cursor = page.next_after;
        seen.extend(page.events);
        if !page.has_more {
            break;
        }
    }
    assert_eq!(seen, expected);
    let empty = run.events(cursor, 1)?;
    assert!(empty.events.is_empty() && !empty.has_more);
    assert_eq!(empty.next_after, cursor);
    let other = ScenarioRun::new()?;
    assert!(other.events(0, 10)?.events.is_empty());
    assert_eq!(run.events(cursor + 20, 2)?.next_after, cursor + 20);
    Ok(())
}

#[test]
fn a_prepared_send_keeps_its_original_metadata_after_admission() -> ScenarioResult {
    let mut run = ScenarioRun::new()?;
    step_ready(&mut run, 1)?;
    run.pause_link(Alice)?;
    let paused = run.snapshot()?;
    assert!(paused.actors[0].link.paused && !paused.actors[0].link.online);
    assert_eq!(run.step()?, Status::Waiting);
    let before = run.events(paused.trace_cursor, 100)?;
    let prepared = &before.events[0];
    assert_eq!(prepared.kind, "prepared");
    assert_eq!(prepared.operation.as_deref(), Some("application"));
    assert_eq!(prepared.submission_id.as_deref(), Some("hello"));
    assert_eq!(prepared.base_epoch, Some(1));
    assert_eq!(prepared.sequence, None);
    assert_eq!(before.events[1].kind, "waiting");
    run.resume_link(Alice)?;
    step_ready(&mut run, 2)?;
    let after = run.events(paused.trace_cursor, 100)?;
    assert!(after.events.starts_with(&before.events));
    let admitted = after.events.iter().find(|e| e.kind == "admitted").unwrap();
    assert_eq!(admitted.sequence, Some(2));
    assert_eq!(admitted.relay_epoch, 1);
    Ok(())
}

#[test]
fn paging_across_relay_restart_preserves_history_and_the_original_receipt() -> ScenarioResult {
    let mut run = ScenarioRun::new()?;
    step_ready(&mut run, 7)?;
    run.pause_link(Charlie)?;
    let before = run.snapshot()?;
    let prefix = run.events(0, 100)?;
    step_ready(&mut run, 1)?;
    let after = run.snapshot()?;
    assert_eq!(after.run_id, before.run_id);
    assert!(after.actors[2].link.paused);
    assert_eq!(after.actors[2].queued_through, 1);
    assert_eq!(after.relay.sequence, before.relay.sequence + 1);
    let suffix = run.events(before.trace_cursor, 100)?;
    assert_eq!(suffix.next_after, after.trace_cursor);
    let kinds: Vec<_> = suffix
        .events
        .iter()
        .take(4)
        .map(|e| e.kind.as_str())
        .collect();
    assert_eq!(
        kinds,
        [
            "prepared",
            "admitted",
            "relay_restarted",
            "receipt_recovered"
        ]
    );
    assert_eq!(suffix.events[1].sequence, Some(5));
    assert_eq!(suffix.events[3].sequence, Some(5));
    assert_eq!(suffix.events[3].target.as_deref(), Some("charlie"));
    assert_eq!(
        suffix
            .events
            .iter()
            .filter(|e| e.kind == "admitted")
            .count(),
        1
    );
    let reopened = run.open_relay()?;
    let full = reopened.events(0, 100)?;
    assert_eq!(full.next_after, after.trace_cursor);
    assert_eq!(
        full.events,
        prefix
            .events
            .into_iter()
            .chain(suffix.events)
            .collect::<Vec<_>>()
    );
    Ok(())
}

#[test]
fn failed_runs_remain_readable_without_exposing_diagnostics() -> ScenarioResult {
    let mut run = ScenarioRun::new()?;
    let db = rusqlite::Connection::open(run.directory.0.join("relay.sqlite"))?;
    db.execute_batch(
        "CREATE TRIGGER interrupt_admission BEFORE INSERT ON events WHEN NEW.kind = 'admitted'
         BEGIN SELECT RAISE(ABORT, 'internal fixture diagnostic'); END;",
    )?;
    assert!(run.step().is_err());
    let snapshot = run.snapshot()?;
    let page = run.events(0, 100)?;
    assert_eq!(snapshot.status, Status::Failed);
    assert_eq!(run.trace_cursor()?, snapshot.trace_cursor);
    assert_eq!(snapshot.trace_cursor, page.next_after);
    assert_eq!(snapshot.relay.epoch, 0);
    assert_eq!(
        snapshot.actors[0].pending_commit_id.as_deref(),
        Some("add-bob")
    );
    assert_eq!(page.events.len(), 2);
    assert_eq!(page.events[1].kind, "failed");
    assert!(!serde_json::to_string(&(snapshot, page))?.contains("internal fixture diagnostic"));
    Ok(())
}

#[test]
fn serialized_debugger_data_contains_only_fixture_metadata() -> ScenarioResult {
    const FIELDS: &str = "
        runId scenario tick phase status traceCursor relay epoch members sequence actors
        authenticatorAgreement device joined appliedEpoch pendingCommitId appliedThrough
        acknowledgedThrough queuedThrough outstanding link online paused fault events nextAfter
        hasMore eventId kind relayEpoch actor sender submissionId operation target baseEpoch
        recipient position messageKind expectedPosition";

    fn check(value: &Value) {
        match value {
            Value::Object(object) => {
                for (key, value) in object {
                    assert!(
                        FIELDS.split_whitespace().any(|field| field == key),
                        "unexpected field {key}"
                    );
                    check(value);
                }
            }
            Value::Array(values) => {
                assert!(
                    !values.iter().any(Value::is_number),
                    "unexpected byte array"
                );
                values.iter().for_each(check);
            }
            Value::String(text) => {
                assert!(
                    text.len() <= 32
                        && text
                            .chars()
                            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
                );
            }
            _ => {}
        }
    }
    let mut run = ScenarioRun::new()?;
    for _ in 0..14 {
        run.step()?;
        check(&serde_json::to_value(run.snapshot()?)?);
    }
    let page = run.events(0, 100)?;
    assert!(!page.has_more);
    check(&serde_json::to_value(page)?);
    Ok(())
}
