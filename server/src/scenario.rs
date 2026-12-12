//! Scripted delivery for one group. Submission order is deterministic,
//! while keys and ciphertexts still use the provider's randomness.

use crate::actor::ActorError;
use crate::actor::storage::{ActorStore, DeliveryOutcome, Winner};
use crate::relay::{Accepted, Rejection, Relay};
use crate::run_directory::RunDirectory;
use crate::submission::{
    Candidate, Change,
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
) -> ScenarioResult<Candidate> {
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
    })
}

/// Check the scripted routing before handing any bytes to an actor.
fn admit(
    relay: &mut Relay,
    candidate: Candidate,
    recipients: &[Device],
) -> ScenarioResult<Accepted> {
    let accepted = relay
        .submit(candidate)
        .map_err(|reason| format!("unexpected rejection {reason:?}"))?;
    if accepted.recipients
        != recipients
            .iter()
            .copied()
            .collect::<std::collections::BTreeSet<_>>()
    {
        return Err("unexpected Commit recipients".into());
    }
    Ok(accepted)
}

fn welcome(accepted: &Accepted, expected: Device) -> ScenarioResult<&[u8]> {
    match &accepted.welcome {
        Some((joiner, message)) if *joiner == expected => Ok(message),
        _ => Err("missing or misdirected Welcome".into()),
    }
}

/// Only first deliveries should be applied at the scripted positions.
fn applied<T>(outcome: DeliveryOutcome<T>) -> ScenarioResult<T> {
    match outcome {
        DeliveryOutcome::Applied { value, .. } => Ok(value),
        DeliveryOutcome::Duplicate { .. } => Err("unexpected duplicate in script".into()),
        DeliveryOutcome::Blocked { .. } => Err("unexpected inbox gap in script".into()),
    }
}

fn commit(
    store: &mut ActorStore,
    group: &GroupId,
    position: u64,
    winner: Winner<'_>,
) -> ScenarioResult {
    applied(store.apply_winner(group, position, winner, |_| Ok(()))?)
}

fn join(
    store: &mut ActorStore,
    group: &GroupId,
    message: &[u8],
    inviter: &CredentialWithKey,
) -> ScenarioResult {
    applied(store.apply(
        group,
        1,
        |actor| Ok(actor.join(message, group, inviter)?),
        |_| Ok(()),
    )?)
}

fn read_message(
    store: &mut ActorStore,
    group: &GroupId,
    position: u64,
    ciphertext: &[u8],
    expected: &[u8],
) -> ScenarioResult {
    let plaintext = applied(store.apply(
        group,
        position,
        |actor| Ok(actor.decrypt(ciphertext)?),
        |_| Ok(()),
    )?)?;
    if plaintext != expected {
        return Err("decrypted message differs from original".into());
    }
    Ok(())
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

/// One fresh database per device. The scripted positions are per recipient.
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

    let mut relay = Relay::new(Alice);
    let add = admit(
        &mut relay,
        invite(&mut alice, &group, "add-bob", Bob, &mut bob, &bob_id)?,
        &[Alice],
    )?;
    commit(&mut alice, &group, 1, Winner::Own(&add.commit))?;
    join(&mut bob, &group, welcome(&add, Bob)?, &alice_id)?;
    check_epoch(&group, 1, &mut [&mut alice, &mut bob])?;
    let first = alice.local(&group, |a| a.encrypt(b"Hello, Bob!"))?;
    read_message(&mut bob, &group, 2, &first, b"Hello, Bob!")?;
    println!("Bob joined at epoch 1 and decrypted Alice's message.");

    let first_add = invite(
        &mut alice,
        &group,
        "first-add-charlie",
        Charlie,
        &mut charlie,
        &charlie_id,
    )?;
    let update = bob.prepare(&group, "bob-update", |b| {
        Ok((b.prepare_self_update()?, Change::SelfUpdate))
    })?;
    let winner = admit(&mut relay, update, &[Alice, Bob])?;
    if !matches!(relay.submit(first_add), Err(Rejection::Stale))
        || relay.epoch != 2
        || winner.welcome.is_some()
    {
        return Err("expected Bob's self-update to win".into());
    }
    alice = alice.reopen()?;
    bob = bob.reopen()?;
    check_epoch(&group, 1, &mut [&mut alice, &mut bob])?;
    commit(&mut bob, &group, 3, Winner::Own(&winner.commit))?;
    commit(&mut alice, &group, 2, Winner::Peer(&winner.commit))?;
    bob = bob.reopen()?;
    check_epoch(&group, 2, &mut [&mut alice, &mut bob])?;
    if !charlie.local(&group, |c| {
        Ok(matches!(c.group(), Err(ActorError::NotJoined)))
    })? {
        return Err("Charlie joined from a losing Add".into());
    }
    let message = bob.local(&group, |b| b.encrypt(b"After the update"))?;
    read_message(&mut alice, &group, 3, &message, b"After the update")?;
    println!(
        "Bob recovered his winning self-update. Alice discarded her stale Add and reached epoch 2."
    );

    let retry = invite(
        &mut alice,
        &group,
        "retry-add-charlie",
        Charlie,
        &mut charlie,
        &charlie_id,
    )?;
    let add = admit(&mut relay, retry, &[Alice, Bob])?;
    commit(&mut alice, &group, 4, Winner::Own(&add.commit))?;
    commit(&mut bob, &group, 4, Winner::Peer(&add.commit))?;
    charlie = charlie.reopen()?;
    join(&mut charlie, &group, welcome(&add, Charlie)?, &alice_id)?;
    check_epoch(&group, 3, &mut [&mut alice, &mut bob, &mut charlie])?;
    expect_rejection(&mut charlie, &group, &first)?;
    let greeting = b"Hello, Bob and Charlie!";
    let current = alice.local(&group, |a| a.encrypt(greeting))?;
    read_message(&mut bob, &group, 5, &current, greeting)?;
    read_message(&mut charlie, &group, 2, &current, greeting)?;
    println!(
        "Charlie joined at epoch 3 using his persisted KeyPackage and decrypted current data."
    );

    let removal = alice.prepare(&group, "remove-charlie", |a| {
        Ok((
            a.prepare_remove(&charlie_id)?.as_commit().to_vec(),
            Change::Remove(Charlie),
        ))
    })?;
    let remove = admit(&mut relay, removal, &[Alice, Bob, Charlie])?;
    commit(&mut alice, &group, 5, Winner::Own(&remove.commit))?;
    commit(&mut bob, &group, 6, Winner::Peer(&remove.commit))?;
    check_epoch(&group, 4, &mut [&mut alice, &mut bob])?;
    let farewell = b"Just us again, Bob.";
    let fresh = alice.local(&group, |a| a.encrypt(farewell))?;
    read_message(&mut bob, &group, 7, &fresh, farewell)?;
    if charlie.local(&group, |c| Ok(c.group()?.epoch().as_u64()))? != 3 {
        return Err("expected Charlie to lag at epoch 3".into());
    }
    expect_rejection(&mut charlie, &group, &fresh)?;
    commit(&mut charlie, &group, 3, Winner::Peer(&remove.commit))?;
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
        let fresh = bob.local(&group, |b| b.encrypt(b"after recovery"))?;
        read_message(&mut alice, &group, 6, &fresh, b"after recovery")
    }
}
