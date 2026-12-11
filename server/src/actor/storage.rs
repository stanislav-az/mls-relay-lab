//! File-backed actor storage experiment. The scenario still drives in-memory
//! actors. These tests run the same MLS operations with a transaction-local actor.

use super::*;
use crate::relay::{Candidate, Change, Device};
use openmls_rust_crypto::RustCrypto;
use openmls_sqlite_storage::{Codec, SqliteStorageProvider};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use std::path::Path;

type Result<T> = std::result::Result<T, Box<dyn Error>>;

#[derive(Default)]
struct JsonCodec;

impl Codec for JsonCodec {
    type Error = serde_json::Error;

    fn to_vec<T: serde::Serialize>(value: &T) -> serde_json::Result<Vec<u8>> {
        serde_json::to_vec(value)
    }

    fn from_slice<T: serde::de::DeserializeOwned>(encoded: &[u8]) -> serde_json::Result<T> {
        serde_json::from_slice(encoded)
    }
}

struct Provider<'tx> {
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

struct ActorStore(Connection);

impl ActorStore {
    fn open(path: &Path) -> Result<Self> {
        let mut connection = Connection::open(path)?;
        SqliteStorageProvider::<JsonCodec, _>::new(&mut connection).run_migrations()?;
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS actor_identity (
                id INTEGER PRIMARY KEY CHECK(id = 1), name TEXT NOT NULL, public_key BLOB NOT NULL
             );
             CREATE TABLE IF NOT EXISTS inbox_progress (
                group_id BLOB PRIMARY KEY NOT NULL, position INTEGER NOT NULL CHECK(position >= 0)
             );
             CREATE TABLE IF NOT EXISTS pending_submission (
                group_id BLOB PRIMARY KEY NOT NULL, submission_id TEXT NOT NULL, candidate BLOB NOT NULL
             );",
        )?;
        Ok(Self(connection))
    }

    fn create_identity(&mut self, name: &str) -> Result<()> {
        let tx = self.0.transaction()?;
        let identity = Identity::new(name, &Provider::new(&tx))?;
        tx.execute(
            "INSERT INTO actor_identity VALUES (1, ?1, ?2)",
            params![name, identity.signer.public()],
        )?;
        tx.commit()?;
        Ok(())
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

    /// The caller supplies the scenario group ID. A registered inbox identifies
    /// an established group in this experiment, which covers active members.
    fn load<'tx>(
        tx: &'tx Transaction<'_>,
        group_id: &GroupId,
    ) -> Result<(Actor<Provider<'tx>>, u64)> {
        let provider = Provider::new(tx);
        let identity = Self::identity(tx, &provider)?;
        let cursor: Option<u64> = tx
            .query_row(
                "SELECT position FROM inbox_progress WHERE group_id = ?1",
                [group_id.as_slice()],
                |row| row.get(0),
            )
            .optional()?;
        let mut membership = Membership::Unjoined;
        if cursor.is_some() {
            let group =
                MlsGroup::load(provider.storage(), group_id)?.ok_or("missing persisted group")?;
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
        Ok((
            Actor {
                provider,
                identity,
                membership,
            },
            cursor.unwrap_or(0),
        ))
    }

    /// Recover the original request when the outcome is still unknown.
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
    fn prepare(
        &mut self,
        group_id: &GroupId,
        id: &str,
        sender: Device,
        operation: impl FnOnce(&mut Actor<Provider<'_>>) -> Result<Change>,
    ) -> Result<Candidate> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (mut actor, _) = Self::load(&tx, group_id)?;
        let base_epoch = actor.group()?.epoch().as_u64();
        let change = operation(&mut actor)?;
        let session = actor.membership.session_mut()?;
        let SubmissionState::Pending { commit_bytes } = &session.submission else {
            return Err("expected a staged Commit".into());
        };
        let candidate = Candidate {
            sender,
            base_epoch,
            commit: commit_bytes.clone(),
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
    fn apply_winner(
        &mut self,
        group_id: &GroupId,
        position: u64,
        winner: Winner<'_>,
        checkpoint: impl Fn(Checkpoint) -> Result<()>,
    ) -> Result<()> {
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
    fn apply<T>(
        &mut self,
        group_id: &GroupId,
        position: u64,
        operation: impl FnOnce(&mut Actor<Provider<'_>>) -> Result<T>,
        checkpoint: impl Fn(Checkpoint) -> Result<()>,
    ) -> Result<T> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (mut actor, cursor) = Self::load(&tx, group_id)?;
        if cursor.checked_add(1) != Some(position) {
            return Err("expected the next inbox position".into());
        }
        let result = operation(&mut actor)?;
        if actor.group()?.group_id() != group_id {
            return Err("delivery group mismatch".into());
        }
        if matches!(
            actor.membership.session_mut()?.submission,
            SubmissionState::Ready
        ) {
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
        Ok(result)
    }
}

enum Winner<'a> {
    Own(&'a [u8]),
    Peer(&'a [u8]),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Checkpoint {
    AfterMls,
    BeforeCommit,
    BeforeAck,
}

mod tests {
    use super::*;
    use std::{
        fs,
        path::PathBuf,
        sync::atomic::{AtomicU64, Ordering},
    };

    struct Database(PathBuf);

    impl Database {
        fn new() -> Result<Self> {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let mut options = fs::DirBuilder::new();
            #[cfg(unix)]
            std::os::unix::fs::DirBuilderExt::mode(&mut options, 0o700);
            loop {
                let directory = std::env::temp_dir().join(format!(
                    "mls-actor-test-{}-{}",
                    std::process::id(),
                    NEXT.fetch_add(1, Ordering::Relaxed)
                ));
                match options.create(&directory) {
                    Ok(()) => return Ok(Self(directory)),
                    Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                    Err(e) => return Err(e.into()),
                }
            }
        }

        fn open(&self) -> Result<ActorStore> {
            ActorStore::open(&self.0.join("actor.sqlite"))
        }
    }

    impl Drop for Database {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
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
            store.create_identity("bob")?;
            let tx = store.0.transaction()?;
            let (bob, _) = ActorStore::load(&tx, &group_id)?;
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
        ) -> Result<()> {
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
        store.create_identity("alice")?;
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
        let (alice, cursor) = ActorStore::load(&tx, &group_id)?;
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
        let (mut bob, cursor) = ActorStore::load(&tx, &f.group_id)?;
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
            assert!(plaintext == b"at epoch two");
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
            reopened.apply(&f.group_id, 2, decrypt, |_| Ok(()))? == b"retry identical ciphertext"
        );
        assert_eq!(f.state(&mut f.db.open()?)?, (Some(1), Some(2)));
        Ok(())
    }
    mod pending;
}
