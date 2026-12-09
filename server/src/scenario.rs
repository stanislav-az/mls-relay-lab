//! Scripted delivery for one group. Submission order is deterministic,
//! while keys and ciphertexts still use the provider's randomness.

use crate::actor::{Actor, ActorError};
use crate::relay::{
    Accepted, Candidate, Change,
    Device::{self, *},
    Rejection, Relay,
};

type ScenarioResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// Each attempt consumes a new KeyPackage, including the losing attempt.
fn invite(alice: &mut Actor, joiner: Device, actor: &Actor) -> ScenarioResult<Candidate> {
    let base_epoch = alice.group()?.epoch().as_u64();
    let add = alice.prepare_add(actor.key_package()?, actor.credential())?;
    Ok(Candidate {
        sender: Alice,
        base_epoch,
        commit: add.commit,
        change: Change::Add {
            joiner,
            welcome: add.welcome,
        },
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

/// Compare authenticators locally so the trace never exposes their values.
fn check_epoch(
    reference: &Actor,
    peers: &[&Actor],
    epoch: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    let group = reference.group()?;
    if !group.is_active()
        || group.epoch().as_u64() != epoch
        || group.members().count() != peers.len() + 1
    {
        return Err("unexpected group state".into());
    }
    for peer in peers {
        let other = peer.group()?;
        if !other.is_active()
            || other.group_id() != group.group_id()
            || other.epoch() != group.epoch()
            || other.epoch_authenticator().as_slice() != group.epoch_authenticator().as_slice()
        {
            return Err("active members disagree on group state".into());
        }
    }
    Ok(())
}

pub(crate) fn run() -> ScenarioResult {
    let mut alice = Actor::new("alice")?;
    let mut bob = Actor::new("bob")?;
    let group = alice.create_group()?;
    let group_id = group.group_id().clone();
    println!(
        "Alice created a group at epoch {} with {} member.",
        group.epoch().as_u64(),
        group.members().count()
    );

    let mut relay = Relay::new(Alice);
    let add = admit(&mut relay, invite(&mut alice, Bob, &bob)?, &[Alice])?;
    alice.apply_own_commit(&add.commit)?;
    bob.join(welcome(&add, Bob)?, &group_id, alice.credential())?;
    check_epoch(&alice, &[&bob], 1)?;
    println!("Bob joined at epoch 1.");

    let plaintext = b"Hello, Bob!";
    let ciphertext = alice.encrypt(plaintext)?;
    if bob.decrypt(&ciphertext)? != plaintext.as_slice() {
        return Err("decrypted message differs from the original".into());
    }
    println!("Bob decrypted Alice's message.");

    let mut charlie = Actor::new("charlie")?;
    // Barrier: both candidates exist before either reaches the relay.
    let first_add = invite(&mut alice, Charlie, &charlie)?;
    let update = Candidate {
        sender: Bob,
        base_epoch: bob.group()?.epoch().as_u64(),
        commit: bob.prepare_self_update()?,
        change: Change::SelfUpdate,
    };
    check_epoch(&alice, &[&bob], 1)?;
    let winner = admit(&mut relay, update, &[Alice, Bob])?;
    if !matches!(relay.submit(first_add), Err(Rejection::Stale))
        || relay.epoch != 2
        || winner.welcome.is_some()
    {
        return Err("expected only Bob's self-update to win".into());
    }
    check_epoch(&alice, &[&bob], 1)?;
    println!("Relay advanced to epoch 2. Bob won and Alice's epoch 1 Add was stale.");

    alice.discard_pending_commit()?;
    bob.apply_own_commit(&winner.commit)?;
    alice.apply_commit(&winner.commit)?;
    check_epoch(&alice, &[&bob], 2)?;
    if !matches!(charlie.group(), Err(ActorError::NotJoined)) {
        return Err("Charlie joined from a losing Add".into());
    }
    let message = bob.encrypt(b"After the update")?;
    if alice.decrypt(&message)?.as_slice() != b"After the update" {
        return Err("epoch 2 message mismatch".into());
    }
    println!("Alice and Bob converged at epoch 2. Charlie received no Welcome.");

    let retry = invite(&mut alice, Charlie, &charlie)?;
    let add = admit(&mut relay, retry, &[Alice, Bob])?;
    alice.apply_own_commit(&add.commit)?;
    bob.apply_commit(&add.commit)?;
    charlie.join(welcome(&add, Charlie)?, &group_id, alice.credential())?;
    check_epoch(&alice, &[&bob, &charlie], 3)?;
    if !matches!(charlie.decrypt(&ciphertext), Err(ActorError::Mls(_))) {
        return Err("expected OpenMLS to reject the pre-join message".into());
    }
    println!("Charlie joined at epoch 3 and could not decrypt the epoch 1 message.");

    let greeting = b"Hello, Bob and Charlie!";
    let current = alice.encrypt(greeting)?;
    if bob.decrypt(&current)? != greeting.as_slice()
        || charlie.decrypt(&current)? != greeting.as_slice()
    {
        return Err("epoch 3 message mismatch".into());
    }
    println!("Bob and Charlie decrypted the epoch 3 message.");

    // Delay Charlie's Commit so the probe exercises his old MLS state.
    let removal = Candidate {
        sender: Alice,
        base_epoch: alice.group()?.epoch().as_u64(),
        commit: alice
            .prepare_remove(charlie.credential())?
            .as_commit()
            .to_vec(),
        change: Change::Remove(Charlie),
    };
    let remove = admit(&mut relay, removal, &[Alice, Bob, Charlie])?;
    alice.apply_own_commit(&remove.commit)?;
    bob.apply_commit(&remove.commit)?;
    check_epoch(&alice, &[&bob], 4)?;
    let farewell = b"Just us again, Bob.";
    let fresh = alice.encrypt(farewell)?;
    if bob.decrypt(&fresh)? != farewell.as_slice() {
        return Err("epoch 4 message mismatch".into());
    }
    if charlie.group()?.epoch().as_u64() != 3
        || !matches!(charlie.decrypt(&fresh), Err(ActorError::Mls(_)))
    {
        return Err("expected Charlie's epoch 3 state to reject the epoch 4 message".into());
    }
    println!("Bob decrypted the epoch 4 message. Charlie's old state could not.");

    charlie.apply_commit(&remove.commit)?;
    if !matches!(charlie.group(), Err(ActorError::NotJoined)) {
        return Err("Charlie retained a session after removal".into());
    }
    println!("Charlie processed his removal and retired his session.");

    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn stale_add_retries_after_self_update_and_charlie_joins_then_leaves() -> super::ScenarioResult
    {
        super::run()
    }
}
