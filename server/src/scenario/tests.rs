use super::*;

#[test]
fn scenario_recovers_all_three_devices_from_sqlite() -> ScenarioResult {
    let directory = RunDirectory::new()?;
    let group = run_in(&directory.0)?;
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
