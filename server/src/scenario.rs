//! Scripted delivery for one group. Submission order is deterministic,
//! while keys and ciphertexts still use the provider's randomness.

mod dispatch;

use crate::actor::ActorError;
use crate::actor::storage::{ActorStore, DeliveryOutcome, PendingApplication};
use crate::relay::{Outcome, Relay, Submission};
use crate::run_directory::RunDirectory;
use crate::submission::{
    Change,
    Device::{self, *},
};
use dispatch::{Actors, Attempts, Fault::*};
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

fn accepted(outcome: Outcome) -> ScenarioResult {
    match outcome {
        Outcome::Accepted { .. } => Ok(()),
        other => Err(format!("unexpected submission outcome {other:?}").into()),
    }
}

/// Only accepted and stale submissions have durable relay receipts. An
/// interrupted submit or cleanup leaves the original request available.
fn submit_application(
    relay: &mut Relay,
    tick: u64,
    sender: Device,
    store: &mut ActorStore,
    application: &PendingApplication,
) -> ScenarioResult<Outcome> {
    let request = Submission::application(
        &application.id,
        sender,
        application.epoch,
        &application.ciphertext,
    );
    let outcome = relay.submit(tick, &request)?;
    match outcome {
        Outcome::Accepted { .. } | Outcome::Stale => {
            store.complete_application(&GroupId::from_slice(relay.group_id()), &application.id)?;
            Ok(outcome)
        }
        other => Err(format!("unexpected application outcome {other:?}").into()),
    }
}

impl Actors {
    fn send(
        &mut self,
        relay: &mut Relay,
        tick: u64,
        id: &str,
        sender: Device,
        plaintext: &[u8],
    ) -> ScenarioResult<Vec<u8>> {
        let group = GroupId::from_slice(relay.group_id());
        let store = match sender {
            Alice => &mut self.alice,
            Bob => &mut self.bob,
            Charlie => &mut self.charlie,
        };
        let application = store.prepare_application(&group, id, plaintext)?;
        accepted(submit_application(
            relay,
            tick,
            sender,
            store,
            &application,
        )?)?;
        Ok(application.ciphertext)
    }
}

fn check_message(attempts: &Attempts, recipient: Device, expected: &[u8]) -> ScenarioResult {
    match attempts.get(&recipient) {
        Some(DeliveryOutcome::Applied {
            value: Some(plaintext),
            ..
        }) if plaintext == expected => Ok(()),
        _ => Err("expected one successful application decryption".into()),
    }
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

fn setup(directory: &Path) -> ScenarioResult<(GroupId, Actors, Relay)> {
    let mut alice = create_actor(directory, Alice)?;
    let bob = create_actor(directory, Bob)?;
    let charlie = create_actor(directory, Charlie)?;
    let group = alice.create_group()?;
    alice = alice.reopen()?;
    check_epoch(&group, 0, &mut [&mut alice])?;
    let actors = Actors::new(&group, alice, bob, charlie)?;
    let relay = Relay::create(&directory.join("relay.sqlite"), group.as_slice(), Alice)?;
    Ok((group, actors, relay))
}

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

fn run_in(directory: &Path) -> ScenarioResult<GroupId> {
    let (group, mut actors, mut relay) = setup(directory)?;
    println!("Alice created a group at epoch 0 with one member.");
    add_bob(&group, &mut actors, &mut relay)?;
    let hello = b"Hello, Bob!";
    // Interrupt the send before admission. Dispatch rediscovers it from SQLite.
    let first = actors
        .alice
        .prepare_application(&group, "hello", hello)?
        .ciphertext;
    actors.alice = actors.alice.reopen()?;
    check_message(&actors.dispatch(&mut relay, 2, &[])?, Bob, hello)?;
    println!("Bob joined at epoch 1 and decrypted Alice's message.");

    let charlie_id = actors.identities[&Charlie].clone();
    invite(
        &mut actors.alice,
        &group,
        "first-add-charlie",
        Charlie,
        &mut actors.charlie,
        &charlie_id,
    )?;
    actors.bob.prepare(&group, "bob-update", |b| {
        Ok((b.prepare_self_update()?, Change::SelfUpdate))
    })?;
    accepted(submit_pending(&mut relay, 3, &actors.bob, &group)?)?;
    if submit_pending(&mut relay, 4, &actors.alice, &group)? != Outcome::Stale {
        return Err("expected Bob's self-update to win".into());
    }
    actors.alice = actors.alice.reopen()?;
    actors.bob = actors.bob.reopen()?;
    check_epoch(&group, 1, &mut [&mut actors.alice, &mut actors.bob])?;
    actors.dispatch(&mut relay, 4, &[(Bob, DropAck)])?;
    actors.bob = actors.bob.reopen()?;
    let retry = actors.dispatch(&mut relay, 5, &[])?;
    if !matches!(retry.get(&Bob), Some(DeliveryOutcome::Duplicate { .. })) {
        return Err("expected a duplicate after Bob's lost acknowledgment".into());
    }
    check_epoch(&group, 2, &mut [&mut actors.alice, &mut actors.bob])?;
    if !actors.charlie.local(&group, |c| {
        Ok(matches!(c.group(), Err(ActorError::NotJoined)))
    })? {
        return Err("Charlie joined from a losing Add".into());
    }
    let text = b"After the update";
    actors.send(&mut relay, 6, "after-update", Bob, text)?;
    actors.dispatch(&mut relay, 6, &[(Alice, DropDelivery)])?;
    check_message(&actors.dispatch(&mut relay, 7, &[])?, Alice, text)?;
    println!(
        "Bob acknowledged his duplicate Commit. Alice discarded her stale Add and reached epoch 2."
    );

    invite(
        &mut actors.alice,
        &group,
        "retry-add-charlie",
        Charlie,
        &mut actors.charlie,
        &charlie_id,
    )?;
    // Lose the response, recover Alice's receipt, and rediscover the queued rows.
    submit_pending(&mut relay, 8, &actors.alice, &group)?;
    drop(relay);
    let mut relay = Relay::open(&directory.join("relay.sqlite"), group.as_slice())?;
    accepted(submit_pending(&mut relay, 8, &actors.alice, &group)?)?;
    actors.dispatch(&mut relay, 8, &[(Charlie, DelayHead)])?;
    let greeting = b"Hello, Bob and Charlie!";
    actors.send(&mut relay, 9, "greeting", Alice, greeting)?;
    let attempts = actors.dispatch(&mut relay, 9, &[(Charlie, DelayHead)])?;
    check_message(&attempts, Bob, greeting)?;
    if !matches!(
        attempts.get(&Charlie),
        Some(DeliveryOutcome::Blocked { .. })
    ) {
        return Err("expected Charlie to wait for his Welcome".into());
    }
    actors.charlie = actors.charlie.reopen()?;
    actors.dispatch(&mut relay, 10, &[])?;
    check_epoch(
        &group,
        3,
        &mut [&mut actors.alice, &mut actors.bob, &mut actors.charlie],
    )?;
    expect_rejection(&mut actors.charlie, &group, &first)?;
    check_message(&actors.dispatch(&mut relay, 11, &[])?, Charlie, greeting)?;
    println!("Charlie's message waited for his Welcome. He joined and decrypted it at epoch 3.");

    actors.alice.prepare(&group, "remove-charlie", |a| {
        Ok((
            a.prepare_remove(&charlie_id)?.as_commit().to_vec(),
            Change::Remove(Charlie),
        ))
    })?;
    accepted(submit_pending(&mut relay, 12, &actors.alice, &group)?)?;
    actors.dispatch(&mut relay, 12, &[(Charlie, Offline)])?;
    check_epoch(&group, 4, &mut [&mut actors.alice, &mut actors.bob])?;
    let farewell = b"Just us again, Bob.";
    let fresh = actors.send(&mut relay, 13, "farewell", Alice, farewell)?;
    check_message(
        &actors.dispatch(&mut relay, 13, &[(Charlie, Offline)])?,
        Bob,
        farewell,
    )?;
    if actors
        .charlie
        .local(&group, |c| Ok(c.group()?.epoch().as_u64()))?
        != 3
    {
        return Err("expected Charlie to lag at epoch 3".into());
    }
    expect_rejection(&mut actors.charlie, &group, &fresh)?;
    actors.dispatch(&mut relay, 14, &[])?;
    actors.charlie = actors.charlie.reopen()?;
    if actors.charlie.applied_through(&group)? != 3
        || !actors.charlie.local(&group, |c| {
            Ok(matches!(c.group(), Err(ActorError::NotJoined)))
        })?
    {
        return Err("Charlie's removal did not survive reopening".into());
    }
    println!("Alice and Bob reached epoch 4. Charlie recovered his removal and inbox position 3.");
    Ok(group)
}

#[cfg(test)]
mod tests;
