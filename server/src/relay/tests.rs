use super::{Device::*, Outcome::*, *};
use crate::run_directory::RunDirectory;
use std::{cell::Cell, sync::Barrier, thread};

const GROUP: &[u8] = b"group";

fn add(joiner: Device, base_epoch: u64) -> Candidate {
    Candidate {
        sender: Alice,
        base_epoch,
        commit: vec![1],
        change: Change::Add {
            joiner,
            welcome: vec![2],
        },
    }
}

fn update(sender: Device, base_epoch: u64) -> Candidate {
    Candidate {
        sender,
        base_epoch,
        commit: vec![3],
        change: Change::SelfUpdate,
    }
}

fn assert_projection(relay: &Relay, epoch: u64, members: &[Device]) -> Result<()> {
    let (stored_epoch, roster): (u64, Vec<u8>) = relay.connection.query_row(
        "SELECT epoch, members FROM groups WHERE group_id = ?1",
        [&relay.group_id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    assert_eq!(stored_epoch, epoch);
    assert_eq!(serde_json::from_slice::<Vec<Device>>(&roster)?, members);
    Ok(())
}

fn assert_counts(relay: &Relay, receipts: u64, envelopes: u64, deliveries: u64) -> Result<()> {
    let counts: (u64, u64, u64, u64) = relay.connection.query_row(
        "SELECT count(*), count(sequence),
                (SELECT count(*) FROM inbox WHERE group_id = ?1),
                (SELECT count(*) FROM events WHERE group_id = ?1)
         FROM submissions WHERE group_id = ?1",
        [&relay.group_id],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    )?;
    assert_eq!(counts, (receipts, envelopes, deliveries, receipts));
    Ok(())
}

fn interrupt(relay: &mut Relay, request: &Submission<'_>, stop: Checkpoint) {
    let error = relay
        .submit_with_checkpoint(1, request, |checkpoint| {
            if checkpoint == stop {
                return Err("interrupted".into());
            }
            Ok(())
        })
        .unwrap_err();
    assert_eq!(error.to_string(), "interrupted");
}

#[test]
fn crash_before_commit_rolls_back_every_write_and_allocation() -> Result<()> {
    let directory = RunDirectory::new()?;
    let path = directory.0.join("relay.sqlite");
    let mut relay = Relay::create(&path, GROUP, Alice)?;
    let candidate = add(Bob, 0);
    let request = Submission::commit("add", &candidate);
    interrupt(&mut relay, &request, Checkpoint::BeforeCommit);
    drop(relay);

    let mut relay = Relay::open(&path, GROUP)?;
    assert_projection(&relay, 0, &[Alice])?;
    assert_counts(&relay, 0, 0, 0)?;
    assert_eq!(relay.submit(2, &request)?, Accepted { sequence: 1 });
    assert_eq!(relay.delivery(1, Alice)?.position, 1);
    assert_eq!(relay.delivery(1, Bob)?.position, 1);
    assert_counts(&relay, 1, 1, 2)
}

#[test]
fn lost_response_preserves_the_original_receipt_echo_and_welcome() -> Result<()> {
    let directory = RunDirectory::new()?;
    let path = directory.0.join("relay.sqlite");
    let mut relay = Relay::create(&path, GROUP, Alice)?;
    let candidate = add(Bob, 0);
    let request = Submission::commit("add", &candidate);
    interrupt(&mut relay, &request, Checkpoint::BeforeResponse);
    drop(relay);

    let mut relay = Relay::open(&path, GROUP)?;
    assert_projection(&relay, 1, &[Alice, Bob])?;
    assert_counts(&relay, 1, 1, 2)?;
    assert!(
        matches!(relay.delivery(1, Alice)?.payload, Payload::Commit(message) if message == [1])
    );
    assert!(matches!(relay.delivery(1, Bob)?.payload, Payload::Welcome(message) if message == [2]));
    assert_eq!(relay.submit(2, &request)?, Accepted { sequence: 1 });

    let changed_welcome = Candidate {
        change: Change::Add {
            joiner: Bob,
            welcome: vec![9],
        },
        ..add(Bob, 0)
    };
    for changed in [
        changed_welcome,
        add(Charlie, 0),
        add(Bob, 1),
        add(Bob, u64::MAX),
        Candidate {
            commit: vec![9],
            ..add(Bob, 0)
        },
        update(Alice, 0),
    ] {
        assert_eq!(
            relay.submit(3, &Submission::commit("add", &changed))?,
            IdempotencyConflict
        );
    }
    assert_eq!(
        relay.submit(3, &Submission::application("add", Alice, 0, &[1]))?,
        IdempotencyConflict
    );
    assert_counts(&relay, 1, 1, 2)?;
    let event: (u64, String) =
        relay
            .connection
            .query_row("SELECT tick, kind FROM events", [], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?;
    assert_eq!(event, (1, "admitted".to_owned()));
    Ok(())
}

#[test]
fn busy_commit_retries_the_entire_admission_once_the_reader_leaves() -> Result<()> {
    let directory = RunDirectory::new()?;
    let path = directory.0.join("relay.sqlite");
    let mut relay = Relay::create(&path, GROUP, Alice)?;
    relay.connection.busy_timeout(Duration::ZERO)?;

    // In rollback journal mode a reader allows BEGIN IMMEDIATE but blocks
    // the writer's COMMIT. Release the read lock on the second attempt.
    let reader = Connection::open(&path)?;
    reader.execute_batch("BEGIN; SELECT epoch FROM groups;")?;
    let attempts = Cell::new(0);
    let candidate = add(Bob, 0);
    let outcome =
        relay.submit_with_checkpoint(1, &Submission::commit("add", &candidate), |stage| {
            if stage == Checkpoint::BeforeCommit {
                attempts.set(attempts.get() + 1);
                if attempts.get() == 2 {
                    reader.execute_batch("COMMIT")?;
                }
            }
            Ok(())
        })?;
    assert_eq!(attempts.get(), 2);
    assert_eq!(outcome, Accepted { sequence: 1 });
    assert_projection(&relay, 1, &[Alice, Bob])?;
    assert_counts(&relay, 1, 1, 2)
}

#[test]
fn concurrent_commits_have_one_winner_and_replay_both_outcomes() -> Result<()> {
    let directory = RunDirectory::new()?;
    let path = directory.0.join("relay.sqlite");
    let mut relay = Relay::create(&path, GROUP, Alice)?;
    relay.submit(1, &Submission::commit("join", &add(Bob, 0)))?;
    let mut peer = Relay::open(&path, GROUP)?;
    let barrier = Barrier::new(2);
    let invite = add(Charlie, 1);
    let update = update(Bob, 1);
    let alice = Submission::commit("race", &invite);
    let bob = Submission::commit("race", &update);
    let (alice_result, bob_result) = thread::scope(|scope| {
        let handle = scope.spawn(|| {
            barrier.wait();
            peer.submit(2, &bob).unwrap()
        });
        barrier.wait();
        let result = relay.submit(2, &alice).unwrap();
        (result, handle.join().unwrap())
    });
    drop(peer);
    drop(relay);

    let mut relay = Relay::open(&path, GROUP)?;
    assert_eq!(relay.submit(3, &alice)?, alice_result);
    assert_eq!(relay.submit(3, &bob)?, bob_result);
    let winner = match (alice_result, bob_result) {
        (Accepted { sequence: 2 }, Stale) => {
            assert_projection(&relay, 2, &[Alice, Bob, Charlie])?;
            assert_counts(&relay, 3, 2, 5)?;
            assert!(matches!(
                relay.delivery(2, Charlie)?.payload,
                Payload::Welcome(_)
            ));
            Alice
        }
        (Stale, Accepted { sequence: 2 }) => {
            assert_projection(&relay, 2, &[Alice, Bob])?;
            assert_counts(&relay, 3, 2, 4)?;
            Bob
        }
        results => panic!("unexpected race outcomes {results:?}"),
    };
    for recipient in [Alice, Bob] {
        let delivery = relay.delivery(2, recipient)?;
        assert_eq!(delivery.sender, winner);
        assert_eq!(delivery.position, 2);
        assert!(matches!(delivery.payload, Payload::Commit(_)));
    }
    Ok(())
}

#[test]
fn inbox_positions_follow_the_original_roster_across_removal() -> Result<()> {
    let directory = RunDirectory::new()?;
    let path = directory.0.join("relay.sqlite");
    let mut relay = Relay::create(&path, GROUP, Alice)?;
    relay.submit(1, &Submission::commit("bob", &add(Bob, 0)))?;
    relay.submit(2, &Submission::commit("charlie", &add(Charlie, 1)))?;
    let greeting = Submission::application("greeting", Alice, 2, &[4]);
    assert_eq!(relay.submit(3, &greeting)?, Accepted { sequence: 3 });
    let removal = Candidate {
        change: Change::Remove(Charlie),
        ..update(Alice, 2)
    };
    assert_eq!(
        relay.submit(4, &Submission::commit("remove", &removal))?,
        Accepted { sequence: 4 }
    );
    assert_eq!(relay.submit(5, &greeting)?, Accepted { sequence: 3 });
    assert_eq!(
        relay.submit(6, &Submission::application("late", Bob, 2, &[5]))?,
        Stale
    );
    assert_eq!(
        relay.submit(7, &Submission::application("fresh", Alice, 3, &[6]))?,
        Accepted { sequence: 5 }
    );
    assert_eq!(
        relay.submit(8, &Submission::application("removed", Charlie, 3, &[7]))?,
        InvalidMembership
    );
    assert_projection(&relay, 3, &[Alice, Bob])?;
    assert_counts(&relay, 6, 5, 11)?;
    assert_eq!(relay.delivery(2, Charlie)?.position, 1);
    let greeting = relay.delivery(3, Charlie)?;
    assert_eq!(greeting.position, 2);
    assert!(matches!(greeting.payload, Payload::Application(message) if message == [4]));
    assert_eq!(relay.delivery(4, Charlie)?.position, 3);
    assert_eq!(relay.delivery(4, Alice)?.position, 3);
    assert_eq!(relay.delivery(5, Bob)?.position, 5);
    assert!(relay.delivery(5, Charlie).is_err());
    assert!(relay.delivery(5, Alice).is_err());
    Ok(())
}

#[test]
fn rejections_leave_the_epoch_available_and_stale_ids_stay_bound() -> Result<()> {
    let directory = RunDirectory::new()?;
    let path = directory.0.join("relay.sqlite");
    let mut relay = Relay::create(&path, GROUP, Alice)?;
    let future = update(Alice, 1);
    let request = Submission::commit("future", &future);
    assert_eq!(relay.submit(1, &request)?, Ahead);
    assert_eq!(
        relay.submit(1, &Submission::commit("distant", &update(Alice, u64::MAX)))?,
        Ahead
    );
    for invalid in [
        update(Charlie, 0),
        add(Alice, 0),
        Candidate {
            change: Change::Remove(Alice),
            ..update(Alice, 0)
        },
        Candidate {
            change: Change::Remove(Bob),
            ..update(Alice, 0)
        },
    ] {
        assert_eq!(
            relay.submit(2, &Submission::commit("invalid", &invalid))?,
            InvalidMembership
        );
    }
    assert_counts(&relay, 0, 0, 0)?;
    relay.submit(3, &Submission::commit("win", &update(Alice, 0)))?;
    assert_eq!(
        relay.submit(3, &Submission::application("win", Alice, 0, &[3]))?,
        IdempotencyConflict
    );
    let stale = add(Bob, 0);
    assert_eq!(relay.submit(4, &Submission::commit("lost", &stale))?, Stale);
    assert_eq!(relay.submit(5, &request)?, Accepted { sequence: 2 });
    drop(relay);
    let mut relay = Relay::open(&path, GROUP)?;
    assert_eq!(relay.submit(6, &Submission::commit("lost", &stale))?, Stale);
    assert_eq!(
        relay.submit(7, &Submission::commit("lost", &add(Bob, 2)))?,
        IdempotencyConflict
    );
    assert_counts(&relay, 3, 2, 2)?;
    let mut other = Relay::create(&path, b"other", Alice)?;
    assert_eq!(
        other.submit(8, &Submission::commit("lost", &stale))?,
        Accepted { sequence: 1 }
    );
    assert_counts(&other, 1, 1, 2)?;
    assert_projection(&relay, 2, &[Alice])
}

#[test]
fn acknowledgment_is_monotonic_and_scoped_to_the_recipient_and_group() -> Result<()> {
    let directory = RunDirectory::new()?;
    let path = directory.0.join("relay.sqlite");
    let mut relay = Relay::create(&path, GROUP, Alice)?;
    relay.submit(1, &Submission::commit("join", &add(Bob, 0)))?;
    relay.submit(2, &Submission::application("hello", Alice, 1, &[4]))?;
    let mut other = Relay::create(&path, b"other", Alice)?;
    other.submit(1, &Submission::commit("join", &add(Bob, 0)))?;
    assert!(other.acknowledge(3, Bob, 2).is_err());
    assert!(relay.acknowledge(3, Alice, 2).is_err());
    assert!(relay.acknowledge(3, Charlie, 1).is_err());
    assert!(relay.acknowledge(3, Bob, 0).is_err());
    assert!(relay.acknowledge(3, Bob, 2)?);
    assert!(!relay.acknowledge(4, Bob, 2)?);
    assert!(!relay.acknowledge(4, Bob, 1)?);
    assert!(relay.acknowledge(4, Bob, 3).is_err());
    assert_eq!(other.pending(Bob, 0)?.unwrap().position, 1);
    assert_eq!(relay.pending(Alice, 0)?.unwrap().position, 1);
    assert!(relay.pending(Bob, 0)?.is_none());
    let count: u64 = relay.connection.query_row(
        "SELECT count(*) FROM events WHERE kind = 'acknowledged'",
        [],
        |row| row.get(0),
    )?;
    assert_eq!(count, 1);
    Ok(())
}

#[test]
fn failed_ack_event_leaves_the_delivery_eligible_after_restart() -> Result<()> {
    let directory = RunDirectory::new()?;
    let path = directory.0.join("relay.sqlite");
    let mut relay = Relay::create(&path, GROUP, Alice)?;
    relay.submit(1, &Submission::commit("join", &add(Bob, 0)))?;
    relay.connection.execute_batch(
        "CREATE TEMP TRIGGER fail_event BEFORE INSERT ON events
         WHEN NEW.kind = 'acknowledged' BEGIN SELECT RAISE(ABORT, 'interrupted'); END;",
    )?;
    assert!(relay.acknowledge(2, Bob, 1).is_err());
    drop(relay);
    let mut relay = Relay::open(&path, GROUP)?;
    assert_eq!(relay.pending(Bob, 0)?.unwrap().position, 1);
    assert!(relay.acknowledge(3, Bob, 1)?);
    assert!(relay.pending(Bob, 0)?.is_none());
    Ok(())
}

#[test]
fn reopening_an_admission_only_store_preserves_history_and_pending_work() -> Result<()> {
    let directory = RunDirectory::new()?;
    let path = directory.0.join("relay.sqlite");
    let mut relay = Relay::create(&path, GROUP, Alice)?;
    relay.submit(1, &Submission::commit("join", &add(Bob, 0)))?;
    // Reproduce the event columns from before delivery tracing.
    relay.connection.execute_batch(
        "ALTER TABLE events RENAME TO original_events;
         CREATE TABLE events (
            event_id INTEGER PRIMARY KEY, tick INTEGER NOT NULL, kind TEXT NOT NULL,
            group_id BLOB NOT NULL, sender TEXT NOT NULL, submission_id TEXT NOT NULL,
            FOREIGN KEY (group_id, sender, submission_id) REFERENCES submissions
         );
         INSERT INTO events SELECT event_id, tick, kind, group_id, sender, submission_id
         FROM original_events;",
    )?;
    drop(relay);
    let mut relay = Relay::open(&path, GROUP)?;
    let delivery = relay.pending(Bob, 0)?.unwrap();
    relay.record_delivery(2, &delivery, DeliveryEvent::Attempted)?;
    assert!(relay.acknowledge(2, Bob, delivery.position)?);
    let count: u64 = relay.connection.query_row(
        "SELECT count(*) FROM events WHERE submission_id = 'join'",
        [],
        |row| row.get(0),
    )?;
    assert_eq!(count, 3);
    Ok(())
}
