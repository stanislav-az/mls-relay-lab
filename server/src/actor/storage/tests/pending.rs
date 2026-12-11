//! Each prepare, delivery, and assertion opens a separate file connection.
use super::*;

fn joined() -> Result<Fixture> {
    let f = Fixture::new()?;
    f.join(&mut f.db.open()?, |_| Ok(()))?;
    Ok(f)
}

fn prepare_add(f: &Fixture, charlie: &Actor) -> Result<Candidate> {
    f.db.open()?
        .prepare(&f.group_id, "add-charlie", Device::Bob, |bob| {
            let add = bob.prepare_add(charlie.key_package()?, charlie.credential())?;
            Ok((
                add.commit,
                Change::Add {
                    joiner: Device::Charlie,
                    welcome: add.welcome,
                },
            ))
        })
}

fn prepare_update(f: &Fixture) -> Result<Candidate> {
    f.db.open()?
        .prepare(&f.group_id, "update-bob", Device::Bob, |bob| {
            Ok((bob.prepare_self_update()?, Change::SelfUpdate))
        })
}

fn assert_pending(f: &Fixture, id: &str, candidate: &Candidate) -> Result<()> {
    let mut store = f.db.open()?;
    let tx = store.0.transaction()?;
    let bob = ActorStore::load(&tx, &f.group_id)?;
    let cursor = ActorStore::cursor(&tx, &f.group_id)?;
    assert_eq!(cursor, 1);
    assert_eq!(bob.group()?.epoch().as_u64(), 1);
    assert_eq!(bob.group()?.members().count(), 2);
    assert!(bob.group()?.pending_commit().is_some());
    let saved = ActorStore::pending(&tx, &f.group_id)?.unwrap();
    assert_eq!(saved.0, id);
    assert!(&saved.1 == candidate);
    Ok(())
}

fn assert_resolved(f: &Fixture, peer: &Actor) -> Result<()> {
    let mut store = f.db.open()?;
    let tx = store.0.transaction()?;
    let bob = ActorStore::load(&tx, &f.group_id)?;
    let cursor = ActorStore::cursor(&tx, &f.group_id)?;
    assert_eq!(cursor, 2);
    assert_eq!(bob.group()?.epoch().as_u64(), 2);
    assert!(bob.group()?.pending_commit().is_none());
    assert!(ActorStore::pending(&tx, &f.group_id)?.is_none());
    assert!(
        bob.group()?.epoch_authenticator().as_slice()
            == peer.group()?.epoch_authenticator().as_slice()
    );
    Ok(())
}

#[test]
fn pending_add_survives_reopen() -> Result<()> {
    let f = joined()?;
    let mut charlie = Actor::new("charlie")?;
    let candidate = prepare_add(&f, &charlie)?;
    assert_pending(&f, "add-charlie", &candidate)?;
    let (_, saved) = ActorStore::pending(&f.db.open()?.0, &f.group_id)?.unwrap();
    f.db.open()?
        .apply_winner(&f.group_id, 2, Winner::Own(&saved.commit), |_| Ok(()))?;
    let Change::Add { welcome, .. } = saved.change else {
        panic!("expected Add")
    };
    charlie.join(&welcome, &f.group_id, &f.bob_credential)?;
    assert_resolved(&f, &charlie)
}

#[test]
fn pending_remove_survives_reopen() -> Result<()> {
    let mut f = joined()?;
    let candidate =
        f.db.open()?
            .prepare(&f.group_id, "remove-alice", Device::Bob, |bob| {
                Ok((
                    bob.prepare_remove(f.alice.credential())?
                        .as_commit()
                        .to_vec(),
                    Change::Remove(Device::Alice),
                ))
            })?;
    assert_pending(&f, "remove-alice", &candidate)?;
    f.db.open()?
        .apply_winner(&f.group_id, 2, Winner::Own(&candidate.commit), |_| Ok(()))?;
    f.alice.apply_commit(&candidate.commit)?;
    assert!(matches!(f.alice.group(), Err(ActorError::NotJoined)));
    let mut store = f.db.open()?;
    let tx = store.0.transaction()?;
    let bob = ActorStore::load(&tx, &f.group_id)?;
    let cursor = ActorStore::cursor(&tx, &f.group_id)?;
    assert_eq!(cursor, 2);
    assert_eq!(bob.group()?.epoch().as_u64(), 2);
    assert_eq!(bob.group()?.members().count(), 1);
    assert!(bob.group()?.pending_commit().is_none());
    assert!(ActorStore::pending(&tx, &f.group_id)?.is_none());
    Ok(())
}

#[test]
fn pending_self_update_survives_reopen() -> Result<()> {
    let f = joined()?;
    let candidate = prepare_update(&f)?;
    assert!(prepare_update(&f).is_err());
    assert_pending(&f, "update-bob", &candidate)
}

#[test]
fn reopened_pending_commit_can_be_merged() -> Result<()> {
    let mut f = joined()?;
    let candidate = prepare_update(&f)?;
    let error =
        f.db.open()?
            .apply_winner(&f.group_id, 2, Winner::Own(b"wrong echo"), |_| Ok(()))
            .unwrap_err();
    assert!(matches!(
        error.downcast_ref::<ActorError>(),
        Some(ActorError::CommitMismatch)
    ));
    assert_pending(&f, "update-bob", &candidate)?;
    f.db.open()?
        .apply_winner(&f.group_id, 2, Winner::Own(&candidate.commit), |_| Ok(()))?;
    f.alice.apply_commit(&candidate.commit)?;
    assert_resolved(&f, &f.alice)
}

#[test]
fn reopened_pending_commit_can_be_discarded() -> Result<()> {
    let mut f = joined()?;
    let candidate = prepare_add(&f, &Actor::new("charlie")?)?;
    assert_pending(&f, "add-charlie", &candidate)?;
    let winner = f.alice.prepare_self_update()?;
    f.alice.apply_own_commit(&winner)?;
    f.db.open()?
        .apply_winner(&f.group_id, 2, Winner::Peer(&winner), |_| Ok(()))?;
    assert_eq!(f.alice.group()?.members().count(), 2);
    assert_resolved(&f, &f.alice)
}

#[test]
fn rollback_restores_pending_commit() -> Result<()> {
    let mut f = joined()?;
    let candidate = prepare_update(&f)?;
    let error =
        f.db.open()?
            .apply_winner(
                &f.group_id,
                2,
                Winner::Own(&candidate.commit),
                fail_at(Checkpoint::BeforeCommit),
            )
            .unwrap_err();
    assert_eq!(error.to_string(), "injected failure");
    assert_pending(&f, "update-bob", &candidate)?;
    f.db.open()?
        .apply_winner(&f.group_id, 2, Winner::Own(&candidate.commit), |_| Ok(()))?;
    f.alice.apply_commit(&candidate.commit)?;
    assert_resolved(&f, &f.alice)
}

#[test]
fn winning_commit_and_discard_are_atomic() -> Result<()> {
    let mut f = joined()?;
    let candidate = prepare_add(&f, &Actor::new("charlie")?)?;
    let winner = f.alice.prepare_self_update()?;
    f.alice.apply_own_commit(&winner)?;
    // Decode fails after the local candidate has already been cleared.
    assert!(
        f.db.open()?
            .apply_winner(&f.group_id, 2, Winner::Peer(&[]), |_| Ok(()))
            .is_err()
    );
    assert_pending(&f, "add-charlie", &candidate)?;
    let error =
        f.db.open()?
            .apply_winner(
                &f.group_id,
                2,
                Winner::Peer(&winner),
                fail_at(Checkpoint::BeforeCommit),
            )
            .unwrap_err();
    assert_eq!(error.to_string(), "injected failure");
    assert_pending(&f, "add-charlie", &candidate)?;
    f.db.open()?
        .apply_winner(&f.group_id, 2, Winner::Peer(&winner), |_| Ok(()))?;
    assert_resolved(&f, &f.alice)
}

#[test]
fn failed_submission_insert_rolls_back_staging() -> Result<()> {
    let f = joined()?;
    let mut store = f.db.open()?;
    store.0.execute_batch(
        "CREATE TEMP TRIGGER fail_insert BEFORE INSERT ON pending_submission
        BEGIN SELECT RAISE(ABORT, 'submission insert failed'); END;",
    )?;
    let result = store.prepare(&f.group_id, "update-bob", Device::Bob, |bob| {
        Ok((bob.prepare_self_update()?, Change::SelfUpdate))
    });
    let error = result.err().expect("expected failed insert");
    assert_eq!(
        error
            .downcast_ref::<rusqlite::Error>()
            .and_then(|e| e.sqlite_error_code()),
        Some(rusqlite::ErrorCode::ConstraintViolation)
    );
    drop(store);
    assert!(ActorStore::pending(&f.db.open()?.0, &f.group_id)?.is_none());
    let candidate = prepare_update(&f)?;
    assert_pending(&f, "update-bob", &candidate)
}
