//! Synthetic per-recipient deliveries against Bob's file-backed inbox.
use super::*;

fn joined() -> Result<Fixture> {
    let f = Fixture::new()?;
    assert_eq!(
        f.join(&mut f.db.open()?, |_| Ok(()))?,
        DeliveryOutcome::Applied {
            applied_through: 1,
            value: ()
        }
    );
    Ok(f)
}

fn deliver_application(
    f: &Fixture,
    position: u64,
    ciphertext: &[u8],
) -> Result<DeliveryOutcome<Vec<u8>>> {
    f.db.open()?.apply(
        &f.group_id,
        position,
        |bob| Ok(bob.decrypt(ciphertext)?),
        |_| Ok(()),
    )
}

#[test]
fn applies_next_inbox_position() -> Result<()> {
    let mut f = joined()?;
    let ciphertext = f.alice.encrypt(b"position two")?;
    assert!(matches!(deliver_application(&f, 2, &ciphertext)?,
        DeliveryOutcome::Applied { applied_through: 2, value } if value == b"position two"));
    assert_eq!(f.state(&mut f.db.open()?)?, (Some(1), Some(2)));
    Ok(())
}

#[test]
fn blocks_future_inbox_position() -> Result<()> {
    let mut f = Fixture::new()?;
    let ciphertext = f.alice.encrypt(b"after Welcome")?;
    assert!(matches!(
        deliver_application(&f, 2, &ciphertext)?,
        DeliveryOutcome::Blocked {
            expected: 1,
            received: 2
        }
    ));
    assert_eq!(f.state(&mut f.db.open()?)?, (None, None));
    f.join(&mut f.db.open()?, |_| Ok(()))?;
    assert!(matches!(deliver_application(&f, 2, &ciphertext)?,
        DeliveryOutcome::Applied { applied_through: 2, value } if value == b"after Welcome"));
    Ok(())
}

#[test]
fn acknowledges_duplicate_without_reprocessing() -> Result<()> {
    let mut f = joined()?;
    let ciphertext = f.alice.encrypt(b"advance")?;
    deliver_application(&f, 2, &ciphertext)?;
    let outcome = f.db.open()?.apply::<()>(
        &f.group_id,
        1,
        |_| panic!("old delivery reached MLS"),
        |_| panic!("duplicate reached a write checkpoint"),
    )?;
    assert_eq!(outcome, DeliveryOutcome::Duplicate { applied_through: 2 });
    Ok(())
}

#[test]
fn lost_ack_does_not_merge_commit_twice() -> Result<()> {
    let mut f = joined()?;
    let commit = f.alice.prepare_self_update()?;
    f.alice.apply_own_commit(&commit)?;
    let err =
        f.db.open()?
            .apply_winner(
                &f.group_id,
                2,
                Winner::Peer(&commit),
                fail_at(Checkpoint::BeforeAck),
            )
            .unwrap_err();
    assert_eq!(err.to_string(), "injected failure");
    assert_eq!(
        f.db.open()?
            .apply_winner(&f.group_id, 2, Winner::Peer(&commit), |_| Ok(()))?,
        DeliveryOutcome::Duplicate { applied_through: 2 }
    );
    assert_eq!(f.state(&mut f.db.open()?)?, (Some(2), Some(2)));
    let ciphertext = f.alice.encrypt(b"after retry")?;
    assert!(matches!(deliver_application(&f, 3, &ciphertext)?,
        DeliveryOutcome::Applied { value, .. } if value == b"after retry"));
    Ok(())
}

#[test]
fn duplicate_application_is_not_decrypted_twice() -> Result<()> {
    let mut f = joined()?;
    let ciphertext = f.alice.encrypt(b"deliver once")?;
    assert!(matches!(deliver_application(&f, 2, &ciphertext)?,
        DeliveryOutcome::Applied { value, .. } if value == b"deliver once"));
    assert!(matches!(
        deliver_application(&f, 2, &ciphertext)?,
        DeliveryOutcome::Duplicate { applied_through: 2 }
    ));
    assert_eq!(f.state(&mut f.db.open()?)?, (Some(1), Some(2)));
    Ok(())
}

#[test]
fn welcome_and_cursor_are_atomic() -> Result<()> {
    let f = Fixture::new()?;
    let err = f
        .join(&mut f.db.open()?, fail_at(Checkpoint::BeforeCommit))
        .unwrap_err();
    assert_eq!(err.to_string(), "injected failure");
    assert_eq!(f.state(&mut f.db.open()?)?, (None, None));
    f.join(&mut f.db.open()?, |_| Ok(()))?;
    assert_eq!(
        f.join(&mut f.db.open()?, |_| Ok(()))?,
        DeliveryOutcome::Duplicate { applied_through: 1 }
    );
    assert_eq!(f.state(&mut f.db.open()?)?, (Some(1), Some(1)));
    Ok(())
}

#[test]
fn removal_preserves_applied_cursor() -> Result<()> {
    let mut f = joined()?;
    let removal = f.alice.prepare_remove(&f.bob_credential)?;
    let commit = removal.as_commit();
    f.alice.apply_own_commit(commit)?;
    let error =
        f.db.open()?
            .apply_winner(
                &f.group_id,
                2,
                Winner::Peer(commit),
                fail_at(Checkpoint::BeforeCommit),
            )
            .unwrap_err();
    assert_eq!(error.to_string(), "injected failure");
    assert_eq!(f.state(&mut f.db.open()?)?, (Some(1), Some(1)));
    assert_eq!(
        f.db.open()?
            .apply_winner(&f.group_id, 2, Winner::Peer(commit), |_| Ok(()))?,
        DeliveryOutcome::Applied {
            applied_through: 2,
            value: ()
        }
    );
    assert_eq!(f.state(&mut f.db.open()?)?, (None, Some(2)));
    assert_eq!(
        f.db.open()?
            .apply_winner(&f.group_id, 2, Winner::Peer(commit), |_| Ok(()))?,
        DeliveryOutcome::Duplicate { applied_through: 2 }
    );
    Ok(())
}

#[test]
fn failed_decryption_does_not_advance_cursor() -> Result<()> {
    let mut f = joined()?;
    let ciphertext = f.alice.encrypt(b"authenticated")?;
    let mut corrupted = ciphertext.clone();
    *corrupted.last_mut().unwrap() ^= 1;
    let err = deliver_application(&f, 2, &corrupted).unwrap_err();
    assert!(matches!(
        err.downcast_ref::<ActorError>(),
        Some(ActorError::Mls(_))
    ));
    assert_eq!(f.state(&mut f.db.open()?)?, (Some(1), Some(1)));
    assert!(matches!(deliver_application(&f, 2, &ciphertext)?,
        DeliveryOutcome::Applied { applied_through: 2, value } if value == b"authenticated"));
    Ok(())
}
