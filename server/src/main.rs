mod actor;

use actor::Actor;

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
    let alice_group = alice.group()?;
    let bob_group = bob.group()?;
    if alice_group.epoch() != bob_group.epoch()
        || alice_group.epoch_authenticator().as_slice()
            != bob_group.epoch_authenticator().as_slice()
    {
        return Err("Alice and Bob disagree on group state".into());
    }
    println!("Bob joined at epoch {}.", bob_group.epoch().as_u64());

    let plaintext = b"Hello, Bob!";
    let ciphertext = alice.encrypt(plaintext)?;
    if bob.decrypt(&ciphertext)? != plaintext.as_slice() {
        return Err("decrypted message differs from the original".into());
    }
    println!("Bob decrypted Alice's message.");
    Ok(())
}
