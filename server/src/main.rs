mod actor;

use actor::{Actor, ActorError};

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

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut alice = Actor::new("alice")?;
    let mut bob = Actor::new("bob")?;
    let group = alice.create_group()?;
    let group_id = group.group_id().clone();
    println!(
        "Alice created a group at epoch {} with {} member.",
        group.epoch().as_u64(),
        group.members().count()
    );

    let add = alice.prepare_add(bob.key_package()?, bob.credential())?;
    // The in-memory scenario accepts this Commit and delivers each recipient's bytes.
    alice.apply_own_commit(&add.commit)?;
    bob.join(&add.welcome, &group_id, alice.credential())?;
    check_epoch(&alice, &[&bob], 1)?;
    println!("Bob joined at epoch 1.");

    let plaintext = b"Hello, Bob!";
    let ciphertext = alice.encrypt(plaintext)?;
    if bob.decrypt(&ciphertext)? != plaintext.as_slice() {
        return Err("decrypted message differs from the original".into());
    }
    println!("Bob decrypted Alice's message.");

    let mut charlie = Actor::new("charlie")?;
    let add = alice.prepare_add(charlie.key_package()?, charlie.credential())?;
    alice.apply_own_commit(&add.commit)?;
    bob.apply_commit(&add.commit)?;
    charlie.join(&add.welcome, &group_id, alice.credential())?;
    check_epoch(&alice, &[&bob, &charlie], 2)?;
    if !matches!(charlie.decrypt(&ciphertext), Err(ActorError::Mls(_))) {
        return Err("expected OpenMLS to reject the pre-join message".into());
    }
    println!("Charlie joined at epoch 2 and could not decrypt the epoch 1 message.");

    let greeting = b"Hello, Bob and Charlie!";
    let current = alice.encrypt(greeting)?;
    if bob.decrypt(&current)? != greeting.as_slice()
        || charlie.decrypt(&current)? != greeting.as_slice()
    {
        return Err("epoch 2 message mismatch".into());
    }
    println!("Bob and Charlie decrypted the epoch 2 message.");

    // Delay Charlie's Commit so the probe exercises his old MLS state.
    let remove = alice.prepare_remove(charlie.credential())?;
    alice.apply_own_commit(remove.as_commit())?;
    bob.apply_commit(remove.as_commit())?;
    check_epoch(&alice, &[&bob], 3)?;
    let farewell = b"Just us again, Bob.";
    let fresh = alice.encrypt(farewell)?;
    if bob.decrypt(&fresh)? != farewell.as_slice() {
        return Err("epoch 3 message mismatch".into());
    }
    if charlie.group()?.epoch().as_u64() != 2
        || !matches!(charlie.decrypt(&fresh), Err(ActorError::Mls(_)))
    {
        return Err("expected Charlie's epoch 2 state to reject the epoch 3 message".into());
    }
    println!("Bob decrypted the epoch 3 message. Charlie's old state could not.");

    charlie.apply_commit(remove.as_commit())?;
    if !matches!(charlie.group(), Err(ActorError::NotJoined)) {
        return Err("Charlie retained a session after removal".into());
    }
    println!("Charlie processed his removal and retired his session.");

    let update = bob.prepare_self_update()?;
    check_epoch(&alice, &[&bob], 3)?;
    bob.apply_own_commit(&update)?;
    alice.apply_commit(&update)?;
    check_epoch(&alice, &[&bob], 4)?;
    let message = bob.encrypt(b"After the update")?;
    if alice.decrypt(&message)?.as_slice() != b"After the update" {
        return Err("epoch 4 message mismatch".into());
    }
    println!(
        "Bob refreshed his key at epoch 4. Alice decrypted his message. The roster is unchanged."
    );
    Ok(())
}
