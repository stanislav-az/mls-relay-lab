//! File-backed actor storage. Each MLS operation uses a transaction-local actor.

use super::*;
use crate::submission::{Candidate, Change, Device};
use openmls_rust_crypto::RustCrypto;
use openmls_sqlite_storage::{Codec, SqliteStorageProvider};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use std::path::Path;

type Result<T> = std::result::Result<T, Box<dyn Error>>;

#[derive(Default)]
pub(crate) struct JsonCodec;

impl Codec for JsonCodec {
    type Error = serde_json::Error;

    fn to_vec<T: serde::Serialize>(value: &T) -> serde_json::Result<Vec<u8>> {
        serde_json::to_vec(value)
    }

    fn from_slice<T: serde::de::DeserializeOwned>(encoded: &[u8]) -> serde_json::Result<T> {
        serde_json::from_slice(encoded)
    }
}

pub(crate) struct Provider<'tx> {
    storage: SqliteStorageProvider<JsonCodec, &'tx Connection>,
    crypto: RustCrypto,
}

impl<'tx> Provider<'tx> {
    fn new(tx: &'tx Transaction<'_>) -> Self {
        Self {
            storage: SqliteStorageProvider::new(tx),
            crypto: RustCrypto::default(),
        }
    }
}

impl<'tx> OpenMlsProvider for Provider<'tx> {
    type StorageProvider = SqliteStorageProvider<JsonCodec, &'tx Connection>;
    type CryptoProvider = RustCrypto;
    type RandProvider = RustCrypto;

    fn storage(&self) -> &Self::StorageProvider {
        &self.storage
    }
    fn crypto(&self) -> &RustCrypto {
        &self.crypto
    }
    fn rand(&self) -> &RustCrypto {
        &self.crypto
    }
}

pub(crate) struct ActorStore(Connection);

/// The immutable request body survives changes to the actor's current epoch.
pub(crate) struct PendingApplication {
    pub id: String,
    pub epoch: u64,
    pub ciphertext: Vec<u8>,
}

impl PendingApplication {
    fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(0)?,
            epoch: row.get(1)?,
            ciphertext: row.get(2)?,
        })
    }
}

impl ActorStore {
    pub(crate) fn open(path: &Path) -> Result<Self> {
        let mut connection = Connection::open(path)?;
        SqliteStorageProvider::<JsonCodec, _>::new(&mut connection).run_migrations()?;
        connection.execute_batch(include_str!("storage/schema.sql"))?;
        Ok(Self(connection))
    }

    /// A failed scenario may already have dropped its connections. Inspection
    /// must never create a replacement database or run migrations.
    pub(crate) fn open_read_only(path: &Path) -> Result<Self> {
        Ok(Self(Connection::open_with_flags(
            path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )?))
    }

    /// Read the applied group and cursor together without loading the signer
    /// or deserializing the outgoing Commit and Welcome.
    pub(crate) fn inspect<T>(
        &mut self,
        group_id: &GroupId,
        inspect: impl FnOnce(Option<&MlsGroup>, u64, Option<String>) -> T,
    ) -> Result<T> {
        let tx = self.0.transaction()?;
        let group = MlsGroup::load(Provider::new(&tx).storage(), group_id)?;
        let pending = tx
            .query_row(
                "SELECT submission_id FROM pending_submission WHERE group_id = ?1",
                [group_id.as_slice()],
                |row| row.get(0),
            )
            .optional()?;
        if group.as_ref().is_some_and(|g| g.pending_commit().is_some()) != pending.is_some() {
            return Err("inconsistent persisted pending submission".into());
        }
        Ok(inspect(
            group.as_ref(),
            Self::cursor(&tx, group_id)?,
            pending,
        ))
    }

    pub(crate) fn create_identity(&mut self, device: Device) -> Result<()> {
        let name = device.identity_name();
        let tx = self.0.transaction()?;
        let identity = Identity::new(name, &Provider::new(&tx))?;
        tx.execute(
            "INSERT INTO actor_identity VALUES (1, ?1, ?2)",
            params![name, identity.signer.public()],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Reopen existing files without accidentally creating an empty replacement.
    pub(crate) fn reopen(self) -> Result<Self> {
        let path = self
            .0
            .path()
            .ok_or("expected file-backed actor")?
            .to_owned();
        drop(self);
        Ok(Self(Connection::open_with_flags(
            path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE,
        )?))
    }

    pub(crate) fn create_group(&mut self) -> Result<GroupId> {
        let tx = self.0.transaction()?;
        let provider = Provider::new(&tx);
        let identity = Self::identity(&tx, &provider)?;
        let mut actor = Actor {
            provider,
            identity,
            membership: Membership::Unjoined,
        };
        let group_id = actor.create_group()?.group_id().clone();
        tx.execute(
            "INSERT INTO inbox_progress VALUES (?1, 0)",
            [group_id.as_slice()],
        )?;
        tx.commit()?;
        Ok(group_id)
    }

    /// Local operations such as encryption and KeyPackage generation also write
    /// OpenMLS state. Publish their output only after committing those writes.
    pub(crate) fn local<T>(
        &mut self,
        group_id: &GroupId,
        operation: impl FnOnce(&mut Actor<Provider<'_>>) -> std::result::Result<T, ActorError>,
    ) -> Result<T> {
        let tx = self.0.transaction()?;
        let mut actor = Self::load(&tx, group_id)?;
        let value = operation(&mut actor)?;
        tx.commit()?;
        Ok(value)
    }

    pub(crate) fn applied_through(&mut self, group_id: &GroupId) -> Result<u64> {
        let tx = self.0.transaction()?;
        Self::cursor(&tx, group_id)
    }

    fn identity(tx: &Transaction<'_>, provider: &Provider<'_>) -> Result<Identity> {
        let (name, public_key): (String, Vec<u8>) = tx.query_row(
            "SELECT name, public_key FROM actor_identity WHERE id = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let signer = SignatureKeyPair::read(
            provider.storage(),
            &public_key,
            CIPHERSUITE.signature_algorithm(),
        )
        .ok_or("missing device signing key")?;
        Ok(Identity {
            credential: CredentialWithKey {
                credential: BasicCredential::new(name.into_bytes()).into(),
                signature_key: public_key.into(),
            },
            signer,
        })
    }

    /// Progress survives retirement of the group. A new inbox starts at zero.
    fn cursor(tx: &Transaction<'_>, group_id: &GroupId) -> Result<u64> {
        Ok(tx
            .query_row(
                "SELECT position FROM inbox_progress WHERE group_id = ?1",
                [group_id.as_slice()],
                |row| row.get(0),
            )
            .optional()?
            .unwrap_or(0))
    }

    fn load<'tx>(tx: &'tx Transaction<'_>, group_id: &GroupId) -> Result<Actor<Provider<'tx>>> {
        let provider = Provider::new(tx);
        let identity = Self::identity(tx, &provider)?;
        let mut membership = Membership::Unjoined;
        if let Some(group) = MlsGroup::load(provider.storage(), group_id)? {
            if !group.is_active() {
                return Err("experiment expects an active group".into());
            }
            let submission = match (group.pending_commit(), Self::pending(tx, group_id)?) {
                (Some(_), Some((_, candidate)))
                    if candidate.base_epoch == group.epoch().as_u64() =>
                {
                    SubmissionState::Pending {
                        commit_bytes: candidate.commit,
                    }
                }
                (None, None) => SubmissionState::Ready,
                _ => return Err("inconsistent persisted pending submission".into()),
            };
            membership = Membership::Member(Box::new(GroupSession { group, submission }));
        }
        Ok(Actor {
            provider,
            identity,
            membership,
        })
    }

    /// One ID identifies one send. While pending, retries reuse the original
    /// envelope without touching the sender ratchet, even after an epoch change.
    pub(crate) fn prepare_application(
        &mut self,
        group_id: &GroupId,
        id: &str,
        plaintext: &[u8],
    ) -> Result<PendingApplication> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(saved) = tx
            .query_row(
                "SELECT submission_id, epoch, ciphertext FROM application_outbox
                 WHERE group_id = ?1 AND submission_id = ?2",
                params![group_id.as_slice(), id],
                PendingApplication::from_row,
            )
            .optional()?
        {
            return Ok(saved);
        }
        let mut actor = Self::load(&tx, group_id)?;
        let epoch = actor.group()?.epoch().as_u64();
        let ciphertext = actor.encrypt(plaintext)?;
        tx.execute(
            "INSERT INTO application_outbox (group_id, submission_id, epoch, ciphertext)
             VALUES (?1, ?2, ?3, ?4)",
            params![group_id.as_slice(), id, epoch, ciphertext],
        )?;
        tx.commit()?;
        Ok(PendingApplication {
            id: id.to_owned(),
            epoch,
            ciphertext,
        })
    }

    pub(crate) fn complete_application(&mut self, group_id: &GroupId, id: &str) -> Result<bool> {
        let num_deleted = self.0.execute(
            "DELETE FROM application_outbox WHERE group_id = ?1 AND submission_id = ?2",
            params![group_id.as_slice(), id],
        )?;
        Ok(num_deleted == 1)
    }

    /// Read in preparation order and release the SQLite statement before sending.
    pub(crate) fn pending_applications(
        &self,
        group_id: &GroupId,
    ) -> Result<Vec<PendingApplication>> {
        let mut statement = self.0.prepare(
            "SELECT submission_id, epoch, ciphertext FROM application_outbox
             WHERE group_id = ?1 ORDER BY rowid",
        )?;
        let rows = statement.query_map([group_id.as_slice()], PendingApplication::from_row)?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// Submit or retry the exact request saved alongside the staged Commit.
    pub(crate) fn pending_submission(&self, group_id: &GroupId) -> Result<(String, Candidate)> {
        Self::pending(&self.0, group_id)?.ok_or_else(|| "no pending submission".into())
    }

    fn pending(connection: &Connection, group_id: &GroupId) -> Result<Option<(String, Candidate)>> {
        let row: Option<(String, Vec<u8>)> = connection
            .query_row(
                "SELECT submission_id, candidate FROM pending_submission WHERE group_id = ?1",
                [group_id.as_slice()],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        row.map(|(id, encoded)| Ok((id, serde_json::from_slice(&encoded)?)))
            .transpose()
    }

    /// Preparing a submission writes both representations, leaving the applied cursor alone.
    pub(crate) fn prepare(
        &mut self,
        group_id: &GroupId,
        id: &str,
        operation: impl FnOnce(&mut Actor<Provider<'_>>) -> Result<(Vec<u8>, Change)>,
    ) -> Result<Candidate> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut actor = Self::load(&tx, group_id)?;
        let sender = Device::from_identity(actor.credential().credential.serialized_content())
            .ok_or("unknown device in actor credential")?;
        let base_epoch = actor.group()?.epoch().as_u64();
        let (commit, change) = operation(&mut actor)?;
        let session = actor.membership.session_mut()?;
        let SubmissionState::Pending { commit_bytes } = &session.submission else {
            return Err("expected a staged Commit".into());
        };
        if commit_bytes != &commit {
            return Err(ActorError::CommitMismatch.into());
        }
        let candidate = Candidate {
            sender,
            base_epoch,
            commit,
            change,
        };
        tx.execute(
            "INSERT INTO pending_submission VALUES (?1, ?2, ?3)",
            params![group_id.as_slice(), id, serde_json::to_vec(&candidate)?],
        )?;
        tx.commit()?;
        Ok(candidate)
    }

    /// Process a confirmed winner. Discarding a losing candidate is part of the
    /// same inbox transaction as authenticating and applying the peer's Commit.
    pub(crate) fn apply_winner(
        &mut self,
        group_id: &GroupId,
        position: u64,
        winner: Winner<'_>,
        checkpoint: impl Fn(Checkpoint) -> Result<()>,
    ) -> Result<DeliveryOutcome<()>> {
        self.apply(
            group_id,
            position,
            |actor| {
                match winner {
                    Winner::Own(echo) => actor.apply_own_commit(echo)?,
                    Winner::Peer(commit) => {
                        if actor.group()?.pending_commit().is_some() {
                            actor.discard_pending_commit()?;
                        }
                        actor.apply_commit(commit)?;
                    }
                }
                Ok(())
            },
            checkpoint,
        )
    }

    /// Discard the working group on every exit. Only committed storage is
    /// used to construct the next actor. Results may be published after commit.
    pub(crate) fn apply<T>(
        &mut self,
        group_id: &GroupId,
        position: u64,
        operation: impl FnOnce(&mut Actor<Provider<'_>>) -> Result<T>,
        checkpoint: impl Fn(Checkpoint) -> Result<()>,
    ) -> Result<DeliveryOutcome<T>> {
        if position == 0 {
            return Err("inbox positions start at one".into());
        }
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let cursor = Self::cursor(&tx, group_id)?;
        if position <= cursor {
            return Ok(DeliveryOutcome::Duplicate {
                applied_through: cursor,
            });
        }
        let expected = cursor + 1; // position > cursor, so the successor fits.
        if position != expected {
            return Ok(DeliveryOutcome::Blocked {
                expected,
                received: position,
            });
        }
        let mut actor = Self::load(&tx, group_id)?;
        let was_member = matches!(actor.membership, Membership::Member(_));
        let result = operation(&mut actor)?;
        let clear_pending = match &actor.membership {
            Membership::Member(session) => {
                if session.group.group_id() != group_id {
                    return Err("delivery group mismatch".into());
                }
                matches!(session.submission, SubmissionState::Ready)
            }
            Membership::Unjoined if was_member => true, // Applied our removal.
            Membership::Unjoined => return Err("delivery did not establish membership".into()),
        };
        if clear_pending {
            tx.execute(
                "DELETE FROM pending_submission WHERE group_id = ?1",
                [group_id.as_slice()],
            )?;
        }
        drop(actor);
        checkpoint(Checkpoint::AfterMls)?;
        tx.execute(
            "INSERT INTO inbox_progress VALUES (?1, ?2)
                    ON CONFLICT(group_id) DO UPDATE SET position = excluded.position",
            params![group_id.as_slice(), position],
        )?;
        checkpoint(Checkpoint::BeforeCommit)?;
        tx.commit()?;
        checkpoint(Checkpoint::BeforeAck)?;
        Ok(DeliveryOutcome::Applied {
            applied_through: position,
            value: result,
        })
    }
}

/// Applied and Duplicate both acknowledge the durable prefix. Only an applied
/// delivery can return an MLS result (such as plaintext) to the caller.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum DeliveryOutcome<T> {
    Applied { applied_through: u64, value: T },
    Duplicate { applied_through: u64 },
    Blocked { expected: u64, received: u64 },
}

impl<T> DeliveryOutcome<T> {
    /// Only a newly applied position can produce an application result.
    pub(crate) fn map<U>(self, convert: impl FnOnce(T) -> U) -> DeliveryOutcome<U> {
        match self {
            Self::Applied {
                applied_through,
                value,
            } => DeliveryOutcome::Applied {
                applied_through,
                value: convert(value),
            },
            Self::Duplicate { applied_through } => DeliveryOutcome::Duplicate { applied_through },
            Self::Blocked { expected, received } => DeliveryOutcome::Blocked { expected, received },
        }
    }
}

pub(crate) enum Winner<'a> {
    Own(&'a [u8]),
    Peer(&'a [u8]),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Checkpoint {
    AfterMls,
    BeforeCommit,
    BeforeAck,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::run_directory::RunDirectory as Database;

    impl Database {
        fn open(&self) -> Result<ActorStore> {
            ActorStore::open(&self.0.join("actor.sqlite"))
        }
    }

    struct Fixture {
        db: Database,
        alice: Actor,
        group_id: GroupId,
        welcome: Vec<u8>,
        bob_credential: CredentialWithKey,
    }

    impl Fixture {
        fn new() -> Result<Self> {
            let db = Database::new()?;
            let mut alice = Actor::new("alice")?;
            let group_id = alice.create_group()?.group_id().clone();
            let mut store = db.open()?;
            store.create_identity(Device::Bob)?;
            let tx = store.0.transaction()?;
            let bob = ActorStore::load(&tx, &group_id)?;
            let bob_credential = bob.credential().clone();
            let package = bob.key_package()?;
            tx.commit()?;
            let add = alice.prepare_add(package, &bob_credential)?;
            alice.apply_own_commit(&add.commit)?;
            Ok(Self {
                db,
                alice,
                group_id,
                welcome: add.welcome,
                bob_credential,
            })
        }

        fn join(
            &self,
            store: &mut ActorStore,
            checkpoint: impl Fn(Checkpoint) -> Result<()>,
        ) -> Result<DeliveryOutcome<()>> {
            store.apply(
                &self.group_id,
                1,
                |bob| Ok(bob.join(&self.welcome, &self.group_id, self.alice.credential())?),
                checkpoint,
            )
        }

        // Query both stores independently so a missing cursor cannot hide a partial MLS write.
        fn state(&self, store: &mut ActorStore) -> Result<(Option<u64>, Option<u64>)> {
            let tx = store.0.transaction()?;
            let epoch = MlsGroup::load(Provider::new(&tx).storage(), &self.group_id)?
                .map(|group| group.epoch().as_u64());
            let cursor = tx
                .query_row(
                    "SELECT position FROM inbox_progress WHERE group_id = ?1",
                    [self.group_id.as_slice()],
                    |r| r.get(0),
                )
                .optional()?;
            Ok((epoch, cursor))
        }
    }

    fn fail_at(target: Checkpoint) -> impl Fn(Checkpoint) -> Result<()> {
        move |point| {
            if point == target {
                Err("injected failure".into())
            } else {
                Ok(())
            }
        }
    }

    #[test]
    fn creator_reopens_epoch_zero_group_and_signing_identity() -> Result<()> {
        let db = Database::new()?;
        let mut store = db.open()?;
        store.create_identity(Device::Alice)?;
        let tx = store.0.transaction()?;
        let provider = Provider::new(&tx);
        let identity = ActorStore::identity(&tx, &provider)?;
        let mut alice = Actor {
            provider,
            identity,
            membership: Membership::Unjoined,
        };
        let group_id = alice.create_group()?.group_id().clone();
        let credential = alice.credential().clone();
        tx.execute(
            "INSERT INTO inbox_progress VALUES (?1, 0)",
            [group_id.as_slice()],
        )?;
        tx.commit()?;
        drop(store);

        let mut store = db.open()?;
        let tx = store.0.transaction()?;
        let alice = ActorStore::load(&tx, &group_id)?;
        let cursor = ActorStore::cursor(&tx, &group_id)?;
        assert_eq!(cursor, 0);
        assert!(alice.credential() == &credential);
        assert_eq!(alice.group()?.epoch().as_u64(), 0);
        assert_eq!(alice.group()?.members().count(), 1);
        Ok(())
    }

    #[test]
    fn welcome_rollback_preserves_key_package_and_reopened_identity_can_send() -> Result<()> {
        let f = Fixture::new()?;
        let mut store = f.db.open()?;
        let failure = f
            .join(&mut store, fail_at(Checkpoint::BeforeCommit))
            .unwrap_err();
        assert_eq!(failure.to_string(), "injected failure");
        assert_eq!(f.state(&mut store)?, (None, None));
        drop(store);
        let mut reopened = f.db.open()?;
        assert_eq!(f.state(&mut reopened)?, (None, None));
        f.join(&mut reopened, |_| Ok(()))?;
        drop(reopened);
        let mut reopened = f.db.open()?;
        let tx = reopened.0.transaction()?;
        let mut bob = ActorStore::load(&tx, &f.group_id)?;
        let cursor = ActorStore::cursor(&tx, &f.group_id)?;
        assert_eq!(cursor, 1);
        assert!(bob.credential() == &f.bob_credential);
        assert_eq!(bob.group()?.members().count(), 2);
        assert!(
            bob.group()?.epoch_authenticator().as_slice()
                == f.alice.group()?.epoch_authenticator().as_slice()
        );
        let ciphertext = bob.encrypt(b"after reopen")?;
        tx.commit()?;
        let mut alice = f.alice;
        assert!(alice.decrypt(&ciphertext)? == b"after reopen");
        Ok(())
    }

    #[test]
    fn commit_and_cursor_recover_together_at_each_checkpoint() -> Result<()> {
        for point in [
            Checkpoint::AfterMls,
            Checkpoint::BeforeCommit,
            Checkpoint::BeforeAck,
        ] {
            let mut f = Fixture::new()?;
            let mut store = f.db.open()?;
            f.join(&mut store, |_| Ok(()))?;
            let commit = f.alice.prepare_self_update()?;
            f.alice.apply_own_commit(&commit)?;
            let apply = |bob: &mut Actor<Provider<'_>>| Ok(bob.apply_commit(&commit)?);
            let failure = store
                .apply(&f.group_id, 2, apply, fail_at(point))
                .unwrap_err();
            assert_eq!(failure.to_string(), "injected failure");
            let expected = if point == Checkpoint::BeforeAck {
                Some(2)
            } else {
                Some(1)
            };
            assert_eq!(f.state(&mut store)?, (expected, expected));
            // An independent connection must observe exactly the same durable state.
            assert_eq!(f.state(&mut f.db.open()?)?, (expected, expected));
            if point != Checkpoint::BeforeAck {
                store.apply(&f.group_id, 2, apply, |_| Ok(()))?;
            }
            drop(store);
            let mut reopened = f.db.open()?;
            assert_eq!(f.state(&mut reopened)?, (Some(2), Some(2)));
            let ciphertext = f.alice.encrypt(b"at epoch two")?;
            let plaintext = reopened.apply(
                &f.group_id,
                3,
                |bob| Ok(bob.decrypt(&ciphertext)?),
                |_| Ok(()),
            )?;
            assert!(
                matches!(plaintext, DeliveryOutcome::Applied { applied_through: 3, value } if value == b"at epoch two")
            );
        }
        Ok(())
    }

    #[test]
    fn failed_cursor_write_rolls_back_receive_ratchet() -> Result<()> {
        let mut f = Fixture::new()?;
        let mut store = f.db.open()?;
        f.join(&mut store, |_| Ok(()))?;
        let ciphertext = f.alice.encrypt(b"retry identical ciphertext")?;
        store.0.execute_batch(
            "CREATE TEMP TRIGGER fail_cursor BEFORE UPDATE ON inbox_progress
            BEGIN SELECT RAISE(ABORT, 'cursor write failed'); END;",
        )?;
        let decrypt = |bob: &mut Actor<Provider<'_>>| Ok(bob.decrypt(&ciphertext)?);
        let error = store
            .apply(&f.group_id, 2, decrypt, |_| Ok(()))
            .unwrap_err();
        assert_eq!(
            error
                .downcast_ref::<rusqlite::Error>()
                .and_then(|e| e.sqlite_error_code()),
            Some(rusqlite::ErrorCode::ConstraintViolation)
        );
        drop(store);
        let mut reopened = f.db.open()?;
        assert_eq!(f.state(&mut reopened)?, (Some(1), Some(1)));
        assert!(
            matches!(reopened.apply(&f.group_id, 2, decrypt, |_| Ok(()))?, DeliveryOutcome::Applied { applied_through: 2, value } if value == b"retry identical ciphertext")
        );
        assert_eq!(f.state(&mut f.db.open()?)?, (Some(1), Some(2)));
        Ok(())
    }
    mod inbox;
    mod outbox;
    mod pending;
}
