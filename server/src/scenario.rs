//! Scripted delivery for one group. Submission order is deterministic,
//! while keys and ciphertexts still use the provider's randomness.

use crate::actor::ActorError;
use crate::actor::storage::{ActorStore, DeliveryOutcome, Winner};
use crate::relay::{Delivery, Outcome, Payload, Relay, Submission};
use crate::run_directory::RunDirectory;
use crate::submission::{
    Change,
    Device::{self, *},
};
use openmls::prelude::{CredentialWithKey, GroupId};
use std::path::Path;

type ScenarioResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// Each attempt consumes a new KeyPackage, including the losing attempt.
fn invite(
    alice: &mut ActorStore,
    group: &GroupId,
    submission_id: &str,
    joiner: Device,
    actor: &mut ActorStore,
    credential: &CredentialWithKey,
) -> ScenarioResult {
    let package = actor.local(group, |actor| actor.key_package())?;
    alice.prepare(group, submission_id, |alice| {
        let add = alice.prepare_add(package, credential)?;
        Ok((
            add.commit,
            Change::Add {
                joiner,
                welcome: add.welcome,
            },
        ))
    })?;
    Ok(())
}

fn submit_pending(
    relay: &mut Relay,
    tick: u64,
    store: &ActorStore,
    group: &GroupId,
) -> ScenarioResult<Outcome> {
    let (id, candidate) = store.pending_submission(group)?;
    relay.submit(tick, &Submission::commit(&id, &candidate))
}

fn accepted(outcome: Outcome) -> ScenarioResult<u64> {
    match outcome {
        Outcome::Accepted { sequence } => Ok(sequence),
        other => Err(format!("unexpected submission outcome {other:?}").into()),
    }
}

fn send(
    relay: &mut Relay,
    tick: u64,
    id: &str,
    group: &GroupId,
    sender: Device,
    store: &mut ActorStore,
    plaintext: &[u8],
) -> ScenarioResult<u64> {
    let (epoch, ciphertext) = store.local(group, |actor| {
        Ok((actor.group()?.epoch().as_u64(), actor.encrypt(plaintext)?))
    })?;
    accepted(relay.submit(
        tick,
        &Submission::application(id, sender, epoch, &ciphertext),
    )?)
}

/// The script schedules each committed inbox row once.
fn applied<T>(outcome: DeliveryOutcome<T>) -> ScenarioResult<T> {
    match outcome {
        DeliveryOutcome::Applied { value, .. } => Ok(value),
        DeliveryOutcome::Duplicate { .. } => Err("unexpected duplicate in script".into()),
        DeliveryOutcome::Blocked { .. } => Err("unexpected inbox gap in script".into()),
    }
}

fn commit(store: &mut ActorStore, group: &GroupId, delivery: Delivery) -> ScenarioResult {
    let Payload::Commit(commit) = delivery.payload else {
        return Err("expected a Commit".into());
    };
    let winner = if delivery.sender == delivery.recipient {
        Winner::Own(&commit)
    } else {
        Winner::Peer(&commit)
    };
    applied(store.apply_winner(group, delivery.position, winner, |_| Ok(()))?)
}

fn join(
    store: &mut ActorStore,
    group: &GroupId,
    delivery: Delivery,
    inviter: &CredentialWithKey,
) -> ScenarioResult {
    let Payload::Welcome(welcome) = delivery.payload else {
        return Err("expected a Welcome".into());
    };
    applied(store.apply(
        group,
        delivery.position,
        |actor| Ok(actor.join(&welcome, group, inviter)?),
        |_| Ok(()),
    )?)
}

fn read_message(
    store: &mut ActorStore,
    group: &GroupId,
    delivery: Delivery,
    expected: &[u8],
) -> ScenarioResult<Vec<u8>> {
    let Payload::Application(ciphertext) = delivery.payload else {
        return Err("expected application data".into());
    };
    let plaintext = applied(store.apply(
        group,
        delivery.position,
        |actor| Ok(actor.decrypt(&ciphertext)?),
        |_| Ok(()),
    )?)?;
    if plaintext != expected {
        return Err("decrypted message differs from original".into());
    }
    Ok(ciphertext)
}

/// These probes deliver ciphertext outside the inbox to check MLS rejection.
fn expect_rejection(store: &mut ActorStore, group: &GroupId, ciphertext: &[u8]) -> ScenarioResult {
    match store.local(group, |actor| actor.decrypt(ciphertext)) {
        Err(err) if matches!(err.downcast_ref::<ActorError>(), Some(ActorError::Mls(_))) => Ok(()),
        _ => Err("expected MLS to reject ciphertext".into()),
    }
}

fn check_epoch(group_id: &GroupId, epoch: u64, actors: &mut [&mut ActorStore]) -> ScenarioResult {
    let mut reference = None;
    let size = actors.len();
    for store in actors {
        let (valid, authenticator) = store.local(group_id, |actor| {
            let group = actor.group()?;
            Ok((
                group.is_active()
                    && group.epoch().as_u64() == epoch
                    && group.members().count() == size,
                group.epoch_authenticator().as_slice().to_vec(),
            ))
        })?;
        if !valid
            || reference
                .as_ref()
                .is_some_and(|expected| expected != &authenticator)
        {
            return Err("active members disagree on group state".into());
        }
        reference = Some(authenticator);
    }
    Ok(())
}

fn create_actor(directory: &Path, device: Device) -> ScenarioResult<ActorStore> {
    let name = device.identity_name();
    let mut store = ActorStore::open(&directory.join(format!("{name}.sqlite")))?;
    store.create_identity(device)?;
    Ok(store)
}

pub(crate) fn run() -> ScenarioResult {
    let directory = RunDirectory::new()?;
    run_in(&directory.0).map(|_| ())
}

/// The script chooses the tick of each submission and when to read its inbox rows.
fn run_in(directory: &Path) -> ScenarioResult<GroupId> {
    let mut alice = create_actor(directory, Alice)?;
    let mut bob = create_actor(directory, Bob)?;
    let mut charlie = create_actor(directory, Charlie)?;
    let group = alice.create_group()?;
    alice = alice.reopen()?;
    check_epoch(&group, 0, &mut [&mut alice])?;
    let alice_id = alice.local(&group, |a| Ok(a.credential().clone()))?;
    let bob_id = bob.local(&group, |a| Ok(a.credential().clone()))?;
    let charlie_id = charlie.local(&group, |a| Ok(a.credential().clone()))?;
    println!("Alice created a group at epoch 0 with one member.");

    let relay_path = directory.join("relay.sqlite");
    let mut relay = Relay::create(&relay_path, group.as_slice(), Alice)?;
    invite(&mut alice, &group, "add-bob", Bob, &mut bob, &bob_id)?;
    let add = accepted(submit_pending(&mut relay, 1, &alice, &group)?)?;
    commit(&mut alice, &group, relay.delivery(add, Alice)?)?;
    join(&mut bob, &group, relay.delivery(add, Bob)?, &alice_id)?;
    check_epoch(&group, 1, &mut [&mut alice, &mut bob])?;
    let hello = b"Hello, Bob!";
    let message = send(&mut relay, 2, "hello", &group, Alice, &mut alice, hello)?;
    let first = read_message(&mut bob, &group, relay.delivery(message, Bob)?, hello)?;
    println!("Bob joined at epoch 1 and decrypted Alice's message.");

    invite(
        &mut alice,
        &group,
        "first-add-charlie",
        Charlie,
        &mut charlie,
        &charlie_id,
    )?;
    bob.prepare(&group, "bob-update", |b| {
        Ok((b.prepare_self_update()?, Change::SelfUpdate))
    })?;
    let winner = accepted(submit_pending(&mut relay, 3, &bob, &group)?)?;
    if submit_pending(&mut relay, 4, &alice, &group)? != Outcome::Stale {
        return Err("expected Bob's self-update to win".into());
    }
    alice = alice.reopen()?;
    bob = bob.reopen()?;
    check_epoch(&group, 1, &mut [&mut alice, &mut bob])?;
    commit(&mut bob, &group, relay.delivery(winner, Bob)?)?;
    commit(&mut alice, &group, relay.delivery(winner, Alice)?)?;
    bob = bob.reopen()?;
    check_epoch(&group, 2, &mut [&mut alice, &mut bob])?;
    if !charlie.local(&group, |c| {
        Ok(matches!(c.group(), Err(ActorError::NotJoined)))
    })? {
        return Err("Charlie joined from a losing Add".into());
    }
    let text = b"After the update";
    let message = send(&mut relay, 5, "after-update", &group, Bob, &mut bob, text)?;
    read_message(&mut alice, &group, relay.delivery(message, Alice)?, text)?;
    println!(
        "Bob recovered his winning self-update. Alice discarded her stale Add and reached epoch 2."
    );

    invite(
        &mut alice,
        &group,
        "retry-add-charlie",
        Charlie,
        &mut charlie,
        &charlie_id,
    )?;
    // Discard the response and recover the sequence from Alice's saved request.
    submit_pending(&mut relay, 6, &alice, &group)?;
    drop(relay);
    let mut relay = Relay::open(&relay_path, group.as_slice())?;
    let add = accepted(submit_pending(&mut relay, 6, &alice, &group)?)?;
    commit(&mut alice, &group, relay.delivery(add, Alice)?)?;
    commit(&mut bob, &group, relay.delivery(add, Bob)?)?;
    charlie = charlie.reopen()?;
    join(
        &mut charlie,
        &group,
        relay.delivery(add, Charlie)?,
        &alice_id,
    )?;
    check_epoch(&group, 3, &mut [&mut alice, &mut bob, &mut charlie])?;
    expect_rejection(&mut charlie, &group, &first)?;
    let greeting = b"Hello, Bob and Charlie!";
    let current = send(
        &mut relay, 7, "greeting", &group, Alice, &mut alice, greeting,
    )?;
    read_message(&mut bob, &group, relay.delivery(current, Bob)?, greeting)?;
    read_message(
        &mut charlie,
        &group,
        relay.delivery(current, Charlie)?,
        greeting,
    )?;
    println!(
        "Charlie joined at epoch 3 using his persisted KeyPackage and decrypted current data."
    );

    alice.prepare(&group, "remove-charlie", |a| {
        Ok((
            a.prepare_remove(&charlie_id)?.as_commit().to_vec(),
            Change::Remove(Charlie),
        ))
    })?;
    let remove = accepted(submit_pending(&mut relay, 8, &alice, &group)?)?;
    commit(&mut alice, &group, relay.delivery(remove, Alice)?)?;
    commit(&mut bob, &group, relay.delivery(remove, Bob)?)?;
    check_epoch(&group, 4, &mut [&mut alice, &mut bob])?;
    let farewell = b"Just us again, Bob.";
    let message = send(
        &mut relay, 9, "farewell", &group, Alice, &mut alice, farewell,
    )?;
    let fresh = read_message(&mut bob, &group, relay.delivery(message, Bob)?, farewell)?;
    if charlie.local(&group, |c| Ok(c.group()?.epoch().as_u64()))? != 3 {
        return Err("expected Charlie to lag at epoch 3".into());
    }
    expect_rejection(&mut charlie, &group, &fresh)?;
    commit(&mut charlie, &group, relay.delivery(remove, Charlie)?)?;
    charlie = charlie.reopen()?;
    if charlie.applied_through(&group)? != 3
        || !charlie.local(&group, |c| {
            Ok(matches!(c.group(), Err(ActorError::NotJoined)))
        })?
    {
        return Err("Charlie's removal did not survive reopening".into());
    }
    println!("Alice and Bob reached epoch 4. Charlie recovered his removal and inbox position 3.");
    Ok(group)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scenario_recovers_all_three_devices_from_sqlite() -> ScenarioResult {
        let directory = RunDirectory::new()?;
        let group = run_in(&directory.0)?;
        let mut alice = ActorStore::open(&directory.0.join("alice.sqlite"))?;
        let mut bob = ActorStore::open(&directory.0.join("bob.sqlite"))?;
        let mut charlie = ActorStore::open(&directory.0.join("charlie.sqlite"))?;
        check_epoch(&group, 4, &mut [&mut alice, &mut bob])?;
        assert_eq!(alice.applied_through(&group)?, 5);
        assert_eq!(bob.applied_through(&group)?, 7);
        assert_eq!(charlie.applied_through(&group)?, 3);
        assert!(charlie.local(&group, |c| Ok(matches!(
            c.group(),
            Err(ActorError::NotJoined)
        )))?);
        let mut relay = Relay::open(&directory.0.join("relay.sqlite"), group.as_slice())?;
        let text = b"after recovery";
        let message = send(&mut relay, 10, "recovery", &group, Bob, &mut bob, text)?;
        read_message(&mut alice, &group, relay.delivery(message, Alice)?, text)?;
        assert_eq!(alice.applied_through(&group)?, 6);
        Ok(())
    }
}
