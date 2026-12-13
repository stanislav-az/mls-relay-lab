use super::*;

mod read_model;

fn add_bob(group: &GroupId, actors: &mut Actors, relay: &mut Relay) -> ScenarioResult {
    invite(
        &mut actors.alice,
        group,
        "add-bob",
        Bob,
        &mut actors.bob,
        &actors.identities[&Bob],
    )?;
    accepted(submit_pending(relay, 1, &actors.alice, group)?)?;
    actors.dispatch(relay, 1, &[])?;
    check_epoch(group, 1, &mut [&mut actors.alice, &mut actors.bob])
}

#[test]
fn online_sender_recovers_unsent_applications_in_preparation_order() -> ScenarioResult {
    let directory = RunDirectory::new()?;
    let (group, mut actors, mut relay) = setup(&directory.0)?;
    add_bob(&group, &mut actors, &mut relay)?;
    let first = actors.bob.prepare_application(&group, "z", b"first")?;
    actors.bob.prepare_application(&group, "a", b"second")?;
    actors.bob = actors.bob.reopen()?;
    assert!(
        actors
            .dispatch(&mut relay, 2, &[(Bob, Offline)])?
            .is_empty()
    );
    assert!(relay.pending(Alice, 0)?.is_none());
    assert_eq!(actors.bob.pending_applications(&group)?.len(), 2);

    actors.dispatch(&mut relay, 3, &[(Alice, Offline)])?;
    assert!(actors.bob.pending_applications(&group)?.is_empty());
    let delivery = relay.pending(Alice, 0)?.unwrap();
    assert!(
        matches!(delivery.payload, crate::relay::Payload::Application(saved) if saved == first.ciphertext)
    );
    check_message(&actors.dispatch(&mut relay, 4, &[])?, Alice, b"first")?;
    check_message(&actors.dispatch(&mut relay, 5, &[])?, Alice, b"second")?;
    assert!(actors.dispatch(&mut relay, 6, &[])?.is_empty());
    Ok(())
}

#[test]
fn lost_application_response_recovers_original_receipt_after_epoch_advance() -> ScenarioResult {
    let directory = RunDirectory::new()?;
    let (group, mut actors, mut relay) = setup(&directory.0)?;
    add_bob(&group, &mut actors, &mut relay)?;
    let saved = actors
        .alice
        .prepare_application(&group, "hello", b"hello")?;
    let original = relay.submit(
        2,
        &Submission::application(&saved.id, Alice, saved.epoch, &saved.ciphertext),
    )?;
    assert_eq!(original, Outcome::Accepted { sequence: 2 });
    drop(saved);
    // Alice misses the receipt. Bob advances the relay before she retries.
    actors.bob.prepare(&group, "update", |bob| {
        Ok((bob.prepare_self_update()?, Change::SelfUpdate))
    })?;
    accepted(submit_pending(&mut relay, 3, &actors.bob, &group)?)?;
    let attempts = actors.dispatch(&mut relay, 3, &[(Alice, Offline)])?;
    check_message(&attempts, Bob, b"hello")?;
    drop(relay);
    let mut relay = Relay::open(&directory.0.join("relay.sqlite"), group.as_slice())?;
    actors.alice = actors.alice.reopen()?;
    let pending = actors.alice.pending_applications(&group)?;
    assert_eq!(pending.len(), 1);
    assert_eq!(
        submit_application(&mut relay, 4, Alice, &mut actors.alice, &pending[0])?,
        original
    );
    assert!(actors.alice.pending_applications(&group)?.is_empty());
    actors.dispatch(&mut relay, 4, &[])?;
    check_epoch(&group, 2, &mut [&mut actors.alice, &mut actors.bob])?;
    assert_eq!(actors.bob.applied_through(&group)?, 3);
    assert!(relay.pending(Bob, 0)?.is_none());
    Ok(())
}

#[test]
fn failed_admission_keeps_the_original_application_for_retry() -> ScenarioResult {
    let directory = RunDirectory::new()?;
    let (group, mut actors, mut relay) = setup(&directory.0)?;
    add_bob(&group, &mut actors, &mut relay)?;
    let db = rusqlite::Connection::open(directory.0.join("relay.sqlite"))?;
    db.execute_batch(
        "CREATE TRIGGER fail_admission BEFORE INSERT ON events WHEN NEW.kind = 'admitted'
         BEGIN SELECT RAISE(ABORT, 'admission interrupted'); END;",
    )?;
    let error = actors
        .send(&mut relay, 2, "hello", Alice, b"hello")
        .unwrap_err();
    assert!(error.to_string().contains("admission interrupted"));
    db.execute_batch("DROP TRIGGER fail_admission")?;
    assert!(relay.pending(Bob, 0)?.is_none());
    actors.alice = actors.alice.reopen()?;
    let pending = actors.alice.pending_applications(&group)?;
    assert_eq!(pending.len(), 1);
    let retry = actors.send(&mut relay, 3, "hello", Alice, b"hello")?;
    assert!(retry == pending[0].ciphertext);
    let history = relay.events(0, 100)?;
    assert_eq!(
        history
            .events
            .iter()
            .filter(
                |event| event.kind == "prepared" && event.submission_id.as_deref() == Some("hello")
            )
            .count(),
        1
    );
    assert!(actors.alice.pending_applications(&group)?.is_empty());
    check_message(&actors.dispatch(&mut relay, 3, &[])?, Bob, b"hello")?;
    Ok(())
}

#[test]
fn interrupted_cleanup_retries_admitted_application_without_duplicate_delivery() -> ScenarioResult {
    let directory = RunDirectory::new()?;
    let (group, mut actors, mut relay) = setup(&directory.0)?;
    add_bob(&group, &mut actors, &mut relay)?;
    let db = rusqlite::Connection::open(directory.0.join("alice.sqlite"))?;
    db.execute_batch(
        "CREATE TRIGGER fail_cleanup BEFORE DELETE ON application_outbox
         BEGIN SELECT RAISE(ABORT, 'cleanup interrupted'); END;",
    )?;
    let error = actors
        .send(&mut relay, 2, "hello", Alice, b"hello")
        .unwrap_err();
    assert!(error.to_string().contains("cleanup interrupted"));
    assert_eq!(relay.pending(Bob, 0)?.unwrap().position, 2);
    db.execute_batch("DROP TRIGGER fail_cleanup")?;
    drop(db);
    actors.alice = actors.alice.reopen()?;
    assert_eq!(actors.alice.pending_applications(&group)?.len(), 1);
    check_message(&actors.dispatch(&mut relay, 3, &[])?, Bob, b"hello")?;
    assert!(actors.alice.pending_applications(&group)?.is_empty());
    assert!(relay.pending(Bob, 0)?.is_none());
    Ok(())
}

#[test]
fn unsubmitted_application_becomes_stale_and_is_retired_without_reencrypting() -> ScenarioResult {
    let directory = RunDirectory::new()?;
    let (group, mut actors, mut relay) = setup(&directory.0)?;
    add_bob(&group, &mut actors, &mut relay)?;
    actors.alice.prepare_application(&group, "late", b"late")?;
    actors.bob.prepare(&group, "update", |bob| {
        Ok((bob.prepare_self_update()?, Change::SelfUpdate))
    })?;
    accepted(submit_pending(&mut relay, 2, &actors.bob, &group)?)?;
    actors.alice = actors.alice.reopen()?;
    actors.dispatch(&mut relay, 3, &[])?;
    check_epoch(&group, 2, &mut [&mut actors.alice, &mut actors.bob])?;
    assert!(actors.alice.pending_applications(&group)?.is_empty());
    let db = rusqlite::Connection::open(directory.0.join("relay.sqlite"))?;
    let stale: bool = db.query_row(
        "SELECT sequence IS NULL AND base_epoch = 1 FROM submissions
         WHERE sender = 'alice' AND submission_id = 'late'",
        [],
        |row| row.get(0),
    )?;
    assert!(stale);
    assert!(actors.dispatch(&mut relay, 4, &[])?.is_empty());
    Ok(())
}

#[test]
fn scenario_recovers_all_three_devices_from_sqlite() -> ScenarioResult {
    let mut run = ScenarioRun::new()?;
    for _ in 0..14 {
        run.step()?;
    }
    assert_eq!(run.status, Status::Completed);
    let ScenarioRun {
        group, directory, ..
    } = run;
    drop(run.stores);
    let alice = ActorStore::open(&directory.0.join("alice.sqlite"))?;
    let bob = ActorStore::open(&directory.0.join("bob.sqlite"))?;
    let charlie = ActorStore::open(&directory.0.join("charlie.sqlite"))?;
    let mut actors = Actors::new(&group, alice, bob, charlie)?;
    check_epoch(&group, 4, &mut [&mut actors.alice, &mut actors.bob])?;
    assert_eq!(actors.alice.applied_through(&group)?, 5);
    assert_eq!(actors.bob.applied_through(&group)?, 7);
    assert_eq!(actors.charlie.applied_through(&group)?, 3);
    assert!(actors.charlie.local(&group, |c| Ok(matches!(
        c.group(),
        Err(ActorError::NotJoined)
    )))?);
    let mut relay = Relay::open(&directory.0.join("relay.sqlite"), group.as_slice())?;
    assert!(actors.dispatch(&mut relay, 15, &[])?.is_empty());
    let text = b"after recovery";
    actors.send(&mut relay, 16, "recovery", Bob, text)?;
    check_message(&actors.dispatch(&mut relay, 16, &[])?, Alice, text)?;
    assert_eq!(actors.alice.applied_through(&group)?, 6);
    Ok(())
}

#[test]
fn lost_commit_ack_retries_only_bob_after_reopening_both_stores() -> ScenarioResult {
    let directory = RunDirectory::new()?;
    let (group, mut actors, mut relay) = setup(&directory.0)?;
    add_bob(&group, &mut actors, &mut relay)?;
    actors.alice.prepare(&group, "update", |actor| {
        Ok((actor.prepare_self_update()?, Change::SelfUpdate))
    })?;
    accepted(submit_pending(&mut relay, 2, &actors.alice, &group)?)?;
    let first = actors.dispatch(&mut relay, 2, &[(Bob, DropAck)])?;
    assert!(matches!(
        first[&Bob],
        DeliveryOutcome::Applied {
            applied_through: 2,
            ..
        }
    ));
    check_epoch(&group, 2, &mut [&mut actors.alice, &mut actors.bob])?;
    drop(relay);
    actors.bob = actors.bob.reopen()?;
    let path = directory.0.join("relay.sqlite");
    let mut relay = Relay::open(&path, group.as_slice())?;
    assert!(relay.pending(Alice, 0)?.is_none());
    assert_eq!(relay.pending(Bob, 0)?.unwrap().position, 2);
    let retry = actors.dispatch(&mut relay, 3, &[])?;
    assert_eq!(retry.len(), 1);
    assert_eq!(
        retry[&Bob],
        DeliveryOutcome::Duplicate { applied_through: 2 }
    );
    assert_eq!(actors.bob.applied_through(&group)?, 2);
    check_epoch(&group, 2, &mut [&mut actors.alice, &mut actors.bob])?;
    drop(relay);
    let mut relay = Relay::open(&path, group.as_slice())?;
    assert!(actors.dispatch(&mut relay, 4, &[])?.is_empty());

    let db = rusqlite::Connection::open(&path)?;
    let mut query = db.prepare(
        "SELECT kind FROM events WHERE recipient = 'bob' AND position = 2 ORDER BY event_id",
    )?;
    let kinds = query
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    assert_eq!(
        kinds,
        [
            "attempted",
            "applied",
            "ack_lost",
            "attempted",
            "duplicate",
            "acknowledged"
        ]
    );
    Ok(())
}

#[test]
fn out_of_order_application_waits_for_welcome_while_bob_progresses() -> ScenarioResult {
    let directory = RunDirectory::new()?;
    let (group, mut actors, mut relay) = setup(&directory.0)?;
    add_bob(&group, &mut actors, &mut relay)?;
    invite(
        &mut actors.alice,
        &group,
        "add-charlie",
        Charlie,
        &mut actors.charlie,
        &actors.identities[&Charlie],
    )?;
    accepted(submit_pending(&mut relay, 2, &actors.alice, &group)?)?;
    actors.dispatch(&mut relay, 2, &[(Charlie, Offline)])?;
    let text = b"hello at epoch two";
    actors.send(&mut relay, 3, "hello", Alice, text)?;
    let early = actors.dispatch(&mut relay, 3, &[(Charlie, DelayHead)])?;
    check_message(&early, Bob, text)?;
    assert_eq!(
        early[&Charlie],
        DeliveryOutcome::Blocked {
            expected: 1,
            received: 2
        }
    );
    assert_eq!(actors.charlie.applied_through(&group)?, 0);
    assert_eq!(relay.pending(Charlie, 0)?.unwrap().position, 1);
    assert!(relay.pending(Bob, 0)?.is_none());

    let welcome = actors.dispatch(&mut relay, 4, &[])?;
    assert!(matches!(
        welcome[&Charlie],
        DeliveryOutcome::Applied {
            applied_through: 1,
            value: None
        }
    ));
    check_epoch(
        &group,
        2,
        &mut [&mut actors.alice, &mut actors.bob, &mut actors.charlie],
    )?;
    let retry = actors.dispatch(&mut relay, 5, &[(Charlie, DropAck)])?;
    check_message(&retry, Charlie, text)?;
    let duplicate = actors.dispatch(&mut relay, 6, &[])?;
    assert_eq!(
        duplicate[&Charlie],
        DeliveryOutcome::Duplicate { applied_through: 2 }
    );
    assert!(actors.dispatch(&mut relay, 7, &[])?.is_empty());
    Ok(())
}

#[test]
fn duplicate_ack_covers_every_contiguous_application_even_beyond_the_retry() -> ScenarioResult {
    let directory = RunDirectory::new()?;
    let (group, mut actors, mut relay) = setup(&directory.0)?;
    add_bob(&group, &mut actors, &mut relay)?;
    for (tick, id) in [(2, "first"), (3, "second")] {
        actors.send(&mut relay, tick, id, Alice, id.as_bytes())?;
    }
    let lost = actors.dispatch(&mut relay, 3, &[(Bob, DropAck)])?;
    check_message(&lost, Bob, b"first")?;
    assert_eq!(relay.pending(Bob, 0)?.unwrap().position, 2);
    let next = actors.dispatch(&mut relay, 4, &[(Bob, DelayHead), (Bob, DropAck)])?;
    check_message(&next, Bob, b"second")?;
    assert_eq!(actors.bob.applied_through(&group)?, 3);
    assert_eq!(relay.pending(Bob, 0)?.unwrap().position, 2);
    let retry = actors.dispatch(&mut relay, 5, &[])?;
    assert_eq!(
        retry[&Bob],
        DeliveryOutcome::Duplicate { applied_through: 3 }
    );
    assert!(!relay.acknowledge(6, Bob, 2)?);
    assert!(actors.dispatch(&mut relay, 6, &[])?.is_empty());
    Ok(())
}

/// Compare the original relay and delivery schedule separately from controls
/// and local preparation. Each run generates new MLS material.
fn trace(run: &ScenarioRun) -> ScenarioResult<Vec<(u64, String)>> {
    let db = rusqlite::Connection::open(run.directory.0.join("relay.sqlite"))?;
    let mut query = db.prepare(
        "SELECT tick, printf('%s %s %s %d', kind, submission_id, recipient, position)
         FROM events WHERE sender IS NOT NULL ORDER BY event_id",
    )?;
    Ok(query
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?)
}

fn step_ready(run: &mut ScenarioRun, count: u64) -> ScenarioResult {
    for _ in 0..count {
        let tick = run.tick;
        assert_eq!(run.step()?, Status::Ready);
        assert_eq!(run.tick, tick + 1);
    }
    Ok(())
}

#[test]
fn stepping_preserves_demo_timing_and_stops_at_completion() -> ScenarioResult {
    let mut run = ScenarioRun::new()?;
    assert_eq!(
        (run.tick, run.phase, run.status),
        (0, Phase::AddBob, Status::Ready)
    );
    assert!(trace(&run)?.is_empty());
    step_ready(&mut run, 3)?;
    assert_eq!(run.phase, Phase::ResolveRace);
    let (actors, relay) = run.stores.as_mut().unwrap();
    check_epoch(&run.group, 1, &mut [&mut actors.alice, &mut actors.bob])?;
    assert_eq!(relay.pending(Bob, 0)?.unwrap().position, 3);
    assert_eq!(
        actors.alice.pending_submission(&run.group)?.0,
        "first-add-charlie"
    );
    step_ready(&mut run, 10)?;
    assert_eq!(run.phase, Phase::CatchUp);
    assert_eq!(run.step()?, Status::Completed);
    let events = trace(&run)?;
    let faults: Vec<_> = events
        .iter()
        .filter(|(_, event)| {
            matches!(
                event.split_whitespace().next(),
                Some("ack_lost" | "duplicate" | "dropped" | "blocked")
            )
        })
        .map(|(tick, event)| (*tick, event.as_str()))
        .collect();
    assert_eq!(
        faults,
        [
            (4, "ack_lost bob-update bob 3"),
            (5, "duplicate bob-update bob 3"),
            (6, "dropped after-update alice 3"),
            (9, "blocked greeting charlie 2"),
        ]
    );
    assert_eq!(run.step()?, Status::Completed);
    assert_eq!(run.tick, 14);
    assert_eq!(trace(&run)?, events);
    Ok(())
}

#[test]
fn paused_senders_hold_direct_submissions_and_recovered_sends() -> ScenarioResult {
    let mut run = ScenarioRun::new()?;
    run.pause_link(Alice)?;
    run.pause_link(Alice)?;
    assert_eq!(run.step()?, Status::Waiting);
    assert_eq!(run.step()?, Status::Waiting);
    assert!(trace(&run)?.is_empty());
    run.resume_link(Alice)?;
    step_ready(&mut run, 1)?;
    run.pause_link(Alice)?;
    let before = trace(&run)?;
    assert_eq!(run.step()?, Status::Waiting);
    assert_eq!(run.step()?, Status::Waiting);
    assert_eq!(trace(&run)?, before);
    let (actors, _) = run.stores.as_mut().unwrap();
    assert_eq!(actors.alice.pending_applications(&run.group)?.len(), 1);
    run.resume_link(Alice)?;
    step_ready(&mut run, 1)?;
    run.pause_link(Bob)?;
    let before = trace(&run)?;
    assert_eq!(run.step()?, Status::Waiting);
    assert_eq!(trace(&run)?, before);
    run.resume_link(Bob)?;
    step_ready(&mut run, 1)?;
    run.pause_link(Alice)?;
    let race = trace(&run)?;
    assert_eq!(run.step()?, Status::Waiting);
    assert_eq!(trace(&run)?, race);
    run.resume_link(Alice)?;
    step_ready(&mut run, 10)?;
    assert_eq!(run.step()?, Status::Completed);
    Ok(())
}

#[test]
fn scripted_faults_wait_for_the_first_eligible_turn_and_replay_deterministically() -> ScenarioResult
{
    fn replay() -> ScenarioResult<Vec<(u64, String)>> {
        let mut run = ScenarioRun::new()?;
        step_ready(&mut run, 3)?;
        run.pause_link(Bob)?;
        assert_eq!(run.step()?, Status::Waiting);
        let (actors, _) = run.stores.as_mut().unwrap();
        assert_eq!(actors.alice.applied_through(&run.group)?, 2);
        assert_eq!(actors.bob.applied_through(&run.group)?, 2);
        run.resume_link(Bob)?;
        step_ready(&mut run, 2)?;
        run.pause_link(Alice)?;
        assert_eq!(run.step()?, Status::Waiting);
        assert_eq!(run.step()?, Status::Waiting);
        run.resume_link(Alice)?;
        step_ready(&mut run, 8)?;
        assert_eq!(run.step()?, Status::Completed);
        trace(&run)
    }

    let events = replay()?;
    assert_eq!(events, replay()?);
    assert!(events.contains(&(5, "ack_lost bob-update bob 3".into())));
    assert!(events.contains(&(6, "duplicate bob-update bob 3".into())));
    assert!(events.contains(&(9, "dropped after-update alice 3".into())));
    assert!(events.contains(&(12, "blocked greeting charlie 2".into())));
    Ok(())
}

#[test]
fn charlie_stays_paused_across_restart_and_catches_up_after_removal() -> ScenarioResult {
    let mut run = ScenarioRun::new()?;
    step_ready(&mut run, 7)?;
    run.pause_link(Charlie)?;
    step_ready(&mut run, 1)?;
    assert_eq!(run.step()?, Status::Waiting);
    assert_eq!(run.step()?, Status::Waiting);
    let (actors, relay) = run.stores.as_mut().unwrap();
    assert_eq!(actors.bob.applied_through(&run.group)?, 5);
    assert_eq!(actors.charlie.applied_through(&run.group)?, 0);
    assert_eq!(relay.pending(Charlie, 0)?.unwrap().position, 1);
    assert_eq!(relay.pending(Charlie, 1)?.unwrap().position, 2);
    assert!(
        !trace(&run)?
            .iter()
            .any(|(_, event)| event.contains(" charlie "))
    );

    run.resume_link(Charlie)?;
    step_ready(&mut run, 3)?;
    assert_eq!(run.phase, Phase::RemoveCharlie);
    assert!(trace(&run)?.contains(&(11, "blocked greeting charlie 2".into())));
    run.pause_link(Charlie)?;
    step_ready(&mut run, 2)?;
    assert_eq!(run.step()?, Status::Waiting);
    let (actors, relay) = run.stores.as_mut().unwrap();
    check_epoch(&run.group, 4, &mut [&mut actors.alice, &mut actors.bob])?;
    assert_eq!(actors.bob.applied_through(&run.group)?, 7);
    assert_eq!(actors.charlie.applied_through(&run.group)?, 2);
    assert_eq!(relay.pending(Charlie, 0)?.unwrap().position, 3);
    assert!(relay.pending(Charlie, 1)?.is_none());
    run.resume_link(Charlie)?;
    assert_eq!(run.step()?, Status::Completed);
    Ok(())
}

#[test]
fn bob_can_catch_up_after_charlie_processes_the_greeting_and_removal() -> ScenarioResult {
    let mut run = ScenarioRun::new()?;
    step_ready(&mut run, 7)?;
    run.pause_link(Bob)?;
    step_ready(&mut run, 3)?;
    assert_eq!(run.step()?, Status::Waiting);
    let (actors, _) = run.stores.as_mut().unwrap();
    assert_eq!(actors.charlie.applied_through(&run.group)?, 2);
    assert_eq!(actors.bob.applied_through(&run.group)?, 3);
    run.resume_link(Bob)?;
    assert_eq!(run.step()?, Status::Waiting);
    step_ready(&mut run, 1)?;

    run.pause_link(Bob)?;
    step_ready(&mut run, 2)?;
    assert_eq!(run.step()?, Status::Waiting);
    let (actors, _) = run.stores.as_mut().unwrap();
    assert_eq!(actors.charlie.applied_through(&run.group)?, 3);
    assert_eq!(actors.bob.applied_through(&run.group)?, 5);
    run.resume_link(Bob)?;
    assert_eq!(run.step()?, Status::Waiting);
    assert_eq!(run.step()?, Status::Completed);
    Ok(())
}

#[test]
fn a_failed_step_is_terminal_and_keeps_the_run_files_for_inspection() -> ScenarioResult {
    let mut run = ScenarioRun::new()?;
    let db = rusqlite::Connection::open(run.directory.0.join("relay.sqlite"))?;
    db.execute_batch(
        "CREATE TRIGGER interrupt BEFORE INSERT ON events
         BEGIN SELECT RAISE(ABORT, 'interrupted'); END;",
    )?;
    assert!(run.step().unwrap_err().to_string().contains("interrupted"));
    assert_eq!(run.status, Status::Failed);
    assert_eq!(run.step()?, Status::Failed);
    assert_eq!(run.tick, 1);
    assert!(trace(&run)?.is_empty());
    Ok(())
}
