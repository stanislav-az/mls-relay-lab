mod actor;

use actor::Actor;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut alice = Actor::new("alice")?;
    let group = alice.create_group()?;
    println!(
        "Alice created a group at epoch {} with {} member.",
        group.epoch().as_u64(),
        group.members().count()
    );
    Ok(())
}
