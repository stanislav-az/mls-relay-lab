use super::*;

#[test]
fn failed_outbox_insert_rolls_back_sender_state_and_retry_encrypts_once() -> Result<()> {
    let mut f = Fixture::new()?;
    let mut bob = f.db.open()?;
    f.join(&mut bob, |_| Ok(()))?;
    // A second connection observes any committed write, including a ratchet
    // update that would be invisible in the group epoch and inbox cursor.
    let observer = f.db.open()?;
    let version = || {
        observer
            .0
            .query_row("PRAGMA data_version", [], |row| row.get::<_, i64>(0))
    };
    let before = version()?;
    bob.0.execute_batch(
        "CREATE TEMP TRIGGER fail_outbox AFTER INSERT ON application_outbox
         BEGIN SELECT RAISE(ABORT, 'outbox write failed'); END;",
    )?;
    let error = bob
        .prepare_application(&f.group_id, "send", b"hello")
        .err()
        .unwrap();
    assert!(error.to_string().contains("outbox write failed"));
    bob = bob.reopen()?;
    assert_eq!(version()?, before);
    assert!(bob.pending_applications(&f.group_id)?.is_empty());

    let original = bob.prepare_application(&f.group_id, "send", b"hello")?;
    let prepared = version()?;
    assert_ne!(prepared, before);
    bob = bob.reopen()?;
    let retry = bob.prepare_application(&f.group_id, "send", b"hello")?;
    assert_eq!(version()?, prepared);
    assert_eq!(retry.epoch, 1);
    assert!(original.ciphertext == retry.ciphertext);
    assert_eq!(f.alice.decrypt(&retry.ciphertext)?, b"hello");
    assert_eq!(bob.applied_through(&f.group_id)?, 1);
    assert!(bob.complete_application(&f.group_id, "send")?);
    assert!(!bob.complete_application(&f.group_id, "send")?);
    assert!(bob.reopen()?.pending_applications(&f.group_id)?.is_empty());
    Ok(())
}
