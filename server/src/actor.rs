//! One MLS participant's view of a scenario.
//!
//! Each [`Actor`] owns its keys and advances its local epoch independently.
//! The scenario driver supplies trusted identities and decides when to deliver
//! each message. For example, Alice invites Bob in three steps.
//!
//! 1. Alice calls [`Actor::create_group`] at epoch 0. Bob gives Alice a fresh
//!    [`Actor::key_package`] while keeping the corresponding private keys.
//! 2. Alice calls [`Actor::prepare_add`]. Her roster and epoch stay unchanged
//!    until the driver returns the accepted Commit to [`Actor::apply_own_commit`].
//! 3. Bob receives the matching Welcome through [`Actor::join`]. Once both
//!    actors reach epoch 1, Alice can [encrypt](Actor::encrypt) a message
//!    and Bob can [decrypt](Actor::decrypt) it.
//!
//! Keep plaintext, wire messages, and epoch authenticators out of logs and
//! debugger responses. Report only the outcomes of local checks.

pub(crate) mod storage;

use std::error::Error;
use std::fmt;

use openmls::prelude::tls_codec::{Deserialize, Serialize};
use openmls::prelude::{
    BasicCredential, Ciphersuite, CredentialWithKey, GroupId, KeyPackage, LeafNodeParameters,
    MlsGroup, MlsGroupJoinConfig, MlsMessageBodyIn, MlsMessageIn, ProcessedMessageContent,
    StagedWelcome,
};
use openmls_basic_credential::SignatureKeyPair;
use openmls_rust_crypto::OpenMlsRustCrypto;
use openmls_traits::OpenMlsProvider;
use openmls_traits::storage::{CURRENT_VERSION, StorageProvider};

/// Shared by all fixture actors for signing keys, KeyPackages, and groups.
const CIPHERSUITE: Ciphersuite = Ciphersuite::MLS_128_DHKEMX25519_AES128GCM_SHA256_Ed25519;

/// Two TLS-encoded MLS messages produced by the same proposed membership change.
/// Deliver the Welcome only if the corresponding Commit wins admission.
pub(crate) struct PreparedAdd {
    /// Deliver to the pre-Add roster, including an exact echo to the author.
    pub commit: Vec<u8>,
    /// Deliver to the joining actor so it can initialize the new epoch.
    pub welcome: Vec<u8>,
}

/// Serialized Remove Commit for every member of the pre-removal roster.
pub(crate) struct PreparedRemove(Vec<u8>);

impl PreparedRemove {
    /// The author receives the same bytes as every other recipient.
    pub(crate) fn as_commit(&self) -> &[u8] {
        &self.0
    }
}

/// State and fixture-policy failures are distinguishable from library failures.
#[derive(Debug)]
pub(crate) enum ActorError {
    AlreadyJoined,
    NotJoined,
    NotMember,
    CommitAlreadyPending,
    NoPendingCommit,
    CommitMismatch,
    UnexpectedCredential,
    UnexpectedGroup,
    UnexpectedMessageType,
    /// The original OpenMLS or provider error is available through `source()`.
    Mls(Box<dyn Error>),
    /// TLS wire encoding or decoding failed.
    Codec(openmls::prelude::tls_codec::Error),
}

impl ActorError {
    fn mls(source: impl Error + 'static) -> Self {
        Self::Mls(Box::new(source))
    }
}

impl fmt::Display for ActorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::AlreadyJoined => "actor already belongs to a group",
            Self::NotJoined => "actor has no active group",
            Self::NotMember => "given credential is not a member of active group",
            Self::CommitAlreadyPending => "a Commit is already pending",
            Self::NoPendingCommit => "no Commit is pending",
            Self::CommitMismatch => "echo differs from the pending Commit",
            Self::UnexpectedCredential => "unexpected credential or signing key",
            Self::UnexpectedGroup => "unexpected group ID",
            Self::UnexpectedMessageType => "unexpected MLS message type",
            Self::Mls(_) => "MLS operation failed",
            Self::Codec(_) => "MLS wire encoding or decoding failed",
        })
    }
}

impl Error for ActorError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Mls(source) => Some(source.as_ref()),
            Self::Codec(source) => Some(source),
            _ => None,
        }
    }
}

impl From<openmls::prelude::tls_codec::Error> for ActorError {
    fn from(source: openmls::prelude::tls_codec::Error) -> Self {
        Self::Codec(source)
    }
}

/// A device's signing keys and the public binding shared with peers.
struct Identity {
    signer: SignatureKeyPair,
    credential: CredentialWithKey,
}

impl Identity {
    /// Generates fresh signing keys and stores them in this device's provider.
    fn new<P: OpenMlsProvider>(name: &str, provider: &P) -> Result<Self, ActorError>
    where
        <P::StorageProvider as StorageProvider<CURRENT_VERSION>>::Error: 'static,
    {
        let signer =
            SignatureKeyPair::new(CIPHERSUITE.signature_algorithm()).map_err(ActorError::mls)?;
        signer.store(provider.storage()).map_err(ActorError::mls)?;
        let credential = CredentialWithKey {
            credential: BasicCredential::new(name.as_bytes().to_vec()).into(),
            signature_key: signer.public().to_vec().into(),
        };
        Ok(Self { signer, credential })
    }
}

/// Only a joined actor can have a pending submission.
enum Membership {
    Unjoined,
    Member(Box<GroupSession>),
}

impl Membership {
    fn session_mut(&mut self) -> Result<&mut GroupSession, ActorError> {
        match self {
            Self::Unjoined => Err(ActorError::NotJoined),
            Self::Member(session) => Ok(session),
        }
    }

    fn join(&mut self, group: MlsGroup) {
        *self = Self::Member(Box::new(GroupSession {
            group,
            submission: SubmissionState::Ready,
        }));
    }
}

/// The applied group remains readable while OpenMLS stages a local change.
struct GroupSession {
    group: MlsGroup,
    submission: SubmissionState,
}

/// OpenMLS owns the staged cryptographic state. The actor keeps the wire
/// bytes to recognize its accepted Commit when the driver delivers it.
enum SubmissionState {
    Ready,
    Pending { commit_bytes: Vec<u8> },
}

/// A single device with its own identity and at most one local MLS group.
pub(crate) struct Actor<P = OpenMlsRustCrypto> {
    /// Cryptography, randomness, and device-local storage.
    provider: P,
    identity: Identity,
    membership: Membership,
}

#[cfg(test)]
impl Actor {
    /// Creates an unjoined actor with a fresh signing key and UTF-8 basic credential.
    /// Fails if the signing key cannot be generated or stored.
    pub(crate) fn new(name: &str) -> Result<Self, ActorError> {
        let provider = OpenMlsRustCrypto::default();
        let identity = Identity::new(name, &provider)?;
        Ok(Self {
            provider,
            identity,
            membership: Membership::Unjoined,
        })
    }
}

impl<P: OpenMlsProvider> Actor<P>
where
    <P::StorageProvider as StorageProvider<CURRENT_VERSION>>::Error: 'static,
{
    /// Creates a group at epoch 0 with this actor as its sole member.
    /// Embeds the ratchet tree in future Welcomes so joiners can reconstruct
    /// the group from the Welcome and their local KeyPackage material.
    ///
    /// Fails if the actor already has a group or OpenMLS cannot create one.
    pub(crate) fn create_group(&mut self) -> Result<&MlsGroup, ActorError> {
        if matches!(self.membership, Membership::Member(_)) {
            return Err(ActorError::AlreadyJoined);
        }

        let group = MlsGroup::builder()
            .ciphersuite(CIPHERSUITE)
            .use_ratchet_tree_extension(true)
            .build(
                &self.provider,
                &self.identity.signer,
                self.identity.credential.clone(),
            )
            .map_err(ActorError::mls)?;
        self.membership.join(group);
        self.group()
    }

    /// Returns the public identity and signing key peers should expect when
    /// checking this actor's KeyPackage or Welcome.
    pub(crate) fn credential(&self) -> &CredentialWithKey {
        &self.identity.credential
    }

    /// Borrows the local group for inspecting its ID, roster, and applied epoch.
    /// Fails before joining or after removal.
    pub(crate) fn group(&self) -> Result<&MlsGroup, ActorError> {
        match &self.membership {
            Membership::Unjoined => Err(ActorError::NotJoined),
            Membership::Member(session) => Ok(&session.group),
        }
    }

    /// Builds a public KeyPackage and stores its private material locally.
    /// Request a fresh package for each Add attempt, even after a lost race.
    ///
    /// Fails if OpenMLS cannot build or store the package.
    pub(crate) fn key_package(&self) -> Result<KeyPackage, ActorError> {
        let bundle = KeyPackage::builder()
            .build(
                CIPHERSUITE,
                &self.provider,
                &self.identity.signer,
                self.identity.credential.clone(),
            )
            .map_err(ActorError::mls)?;
        Ok(bundle.key_package().clone())
    }

    /// Stages an Add using the public `joiner_key_package`. Supply `expected_joiner`
    /// independently from the scenario's trusted identity bindings.
    ///
    /// Returns the Commit and Welcome for delivery. The current epoch stays
    /// in effect until [`Self::apply_own_commit`] merges the pending change.
    ///
    /// Fails if unjoined, if another Commit is pending, if the joiner's identity
    /// differs, or if staging or encoding fails.
    pub(crate) fn prepare_add(
        &mut self,
        joiner_key_package: KeyPackage,
        expected_joiner: &CredentialWithKey,
    ) -> Result<PreparedAdd, ActorError> {
        let session = self.membership.session_mut()?;
        if matches!(session.submission, SubmissionState::Pending { .. }) {
            return Err(ActorError::CommitAlreadyPending);
        }
        let leaf = joiner_key_package.leaf_node();
        if leaf.credential() != &expected_joiner.credential
            || leaf.signature_key() != &expected_joiner.signature_key
        {
            return Err(ActorError::UnexpectedCredential);
        }
        let (commit, welcome, _) = session
            .group
            .add_members(&self.provider, &self.identity.signer, &[joiner_key_package])
            .map_err(ActorError::mls)?;
        let encoded = commit.tls_serialize_detached().and_then(|commit| {
            let welcome = welcome.tls_serialize_detached()?;
            Ok(PreparedAdd { commit, welcome })
        });
        let add = match encoded {
            Ok(add) => add,
            Err(error) => {
                // No submission can be delivered, so undo the local staging.
                session
                    .group
                    .clear_pending_commit(self.provider.storage())
                    .map_err(ActorError::mls)?;
                return Err(error.into());
            }
        };
        session.submission = SubmissionState::Pending {
            commit_bytes: add.commit.clone(),
        };
        Ok(add)
    }

    /// Stages removal of the exact fixture credential and signing key.
    /// Returns NotMember if no leaf matches both, even if a name matches.
    /// The applied roster stays unchanged until the accepted Commit is merged.
    pub(crate) fn prepare_remove(
        &mut self,
        expected_member: &CredentialWithKey,
    ) -> Result<PreparedRemove, ActorError> {
        let session = self.membership.session_mut()?;
        if matches!(session.submission, SubmissionState::Pending { .. }) {
            return Err(ActorError::CommitAlreadyPending);
        }
        let member = session
            .group
            .members()
            .find(|member| {
                member.credential == expected_member.credential
                    && member.signature_key == expected_member.signature_key.as_slice()
            })
            .map(|member| member.index)
            .ok_or(ActorError::NotMember)?;
        let (commit, _, _) = session
            .group
            .remove_members(&self.provider, &self.identity.signer, &[member])
            .map_err(ActorError::mls)?;
        self.record_commit(commit).map(PreparedRemove)
    }

    /// Stages a fresh leaf encryption key while retaining the signing identity.
    /// The harness uses inline proposals only, so no queued membership changes
    /// accompany this Commit. Deliver it to the whole roster, including its author.
    pub(crate) fn prepare_self_update(&mut self) -> Result<Vec<u8>, ActorError> {
        let session = self.membership.session_mut()?;
        if matches!(session.submission, SubmissionState::Pending { .. }) {
            return Err(ActorError::CommitAlreadyPending);
        }
        let (commit, _, _) = session
            .group
            .self_update(
                &self.provider,
                &self.identity.signer,
                LeafNodeParameters::default(),
            )
            .map_err(ActorError::mls)?
            .into_contents();
        self.record_commit(commit)
    }

    /// Retain the exact echo for a Commit without a Welcome. Roll back
    /// OpenMLS staging if the driver cannot receive an encoded message.
    fn record_commit(
        &mut self,
        commit: openmls::prelude::MlsMessageOut,
    ) -> Result<Vec<u8>, ActorError> {
        let session = self.membership.session_mut()?;
        let commit_bytes = match commit.tls_serialize_detached() {
            Ok(encoded) => encoded,
            Err(error) => {
                session
                    .group
                    .clear_pending_commit(self.provider.storage())
                    .map_err(ActorError::mls)?;
                return Err(error.into());
            }
        };
        session.submission = SubmissionState::Pending {
            commit_bytes: commit_bytes.clone(),
        };
        Ok(commit_bytes)
    }

    /// Merges this actor's pending Commit and advances its local epoch.
    /// The driver supplies the exact bytes of the accepted Commit as `accepted_commit_bytes`.
    ///
    /// A missing or mismatched echo leaves the pending change intact. Also
    /// fails if the group is absent or OpenMLS cannot merge the change.
    pub(crate) fn apply_own_commit(
        &mut self,
        accepted_commit_bytes: &[u8],
    ) -> Result<(), ActorError> {
        let session = self.membership.session_mut()?;
        let SubmissionState::Pending { commit_bytes } = &session.submission else {
            return Err(ActorError::NoPendingCommit);
        };
        if commit_bytes.as_slice() != accepted_commit_bytes {
            return Err(ActorError::CommitMismatch);
        }
        session
            .group
            .merge_pending_commit(&self.provider)
            .map_err(ActorError::mls)?;
        session.submission = SubmissionState::Ready;
        Ok(())
    }

    /// Abandon a definitively losing candidate. A missing response alone
    /// is insufficient because the relay might already have accepted it.
    pub(crate) fn discard_pending_commit(&mut self) -> Result<(), ActorError> {
        let session = self.membership.session_mut()?;
        if !matches!(session.submission, SubmissionState::Pending { .. }) {
            return Err(ActorError::NoPendingCommit);
        }
        session
            .group
            .clear_pending_commit(self.provider.storage())
            .map_err(ActorError::mls)?;
        session.submission = SubmissionState::Ready;
        Ok(())
    }

    /// Authenticates and merges another member's accepted Commit.
    /// A successful merge supersedes any local candidate. If the Commit
    /// removes this device, retire its session but retain its identity and
    /// provider. Authors use [`Self::apply_own_commit`] for their own echo.
    pub(crate) fn apply_commit(&mut self, commit_bytes: &[u8]) -> Result<(), ActorError> {
        let session = self.membership.session_mut()?;
        let message = MlsMessageIn::tls_deserialize_exact(commit_bytes)?
            .try_into_protocol_message()
            .map_err(|_| ActorError::UnexpectedMessageType)?;
        let processed = session
            .group
            .process_message(&self.provider, message)
            .map_err(ActorError::mls)?;
        let staged_commit = match processed.into_content() {
            ProcessedMessageContent::StagedCommitMessage(msg) => Ok(*msg),
            _ => Err(ActorError::UnexpectedMessageType),
        }?;
        session
            .group
            .merge_staged_commit(&self.provider, staged_commit)
            .map_err(ActorError::mls)?;
        if session.group.is_active() {
            session.submission = SubmissionState::Ready;
        } else {
            session
                .group
                .delete(self.provider.storage())
                .map_err(ActorError::mls)?;
            self.membership = Membership::Unjoined;
        }
        Ok(())
    }

    /// Joins from a serialized Welcome using the private material retained by
    /// [`Self::key_package`]. The driver supplies the `expected_group_id` and
    /// `expected_inviter` so the actor can verify both before installing the group.
    ///
    /// Fails if already joined, if the Welcome cannot be decoded or processed,
    /// or if the group ID, sender credential, or sender signing key differs.
    pub(crate) fn join(
        &mut self,
        welcome_bytes: &[u8],
        expected_group_id: &GroupId,
        expected_inviter: &CredentialWithKey,
    ) -> Result<(), ActorError> {
        if matches!(self.membership, Membership::Member(_)) {
            return Err(ActorError::AlreadyJoined);
        }
        let MlsMessageBodyIn::Welcome(welcome) =
            MlsMessageIn::tls_deserialize_exact(welcome_bytes)?.extract()
        else {
            return Err(ActorError::UnexpectedMessageType);
        };
        let staged = StagedWelcome::new_from_welcome(
            &self.provider,
            // Joined members can also author self-contained Welcomes.
            &MlsGroupJoinConfig::builder()
                .use_ratchet_tree_extension(true)
                .build(),
            welcome,
            None,
        )
        .map_err(ActorError::mls)?;
        if staged.group_context().group_id() != expected_group_id {
            return Err(ActorError::UnexpectedGroup);
        }
        let sender = staged.welcome_sender().map_err(ActorError::mls)?;
        if sender.credential() != &expected_inviter.credential
            || sender.signature_key() != &expected_inviter.signature_key
        {
            return Err(ActorError::UnexpectedCredential);
        }
        let group = staged.into_group(&self.provider).map_err(ActorError::mls)?;
        self.membership.join(group);
        Ok(())
    }

    /// Encrypts application bytes at the applied epoch and returns a serialized
    /// MLS message for the other members. Sending advances the sender's message
    /// ratchet within the same epoch.
    ///
    /// Fails without a group or if OpenMLS cannot create or encode the message.
    pub(crate) fn encrypt(&mut self, plaintext: &[u8]) -> Result<Vec<u8>, ActorError> {
        let group = &mut self.membership.session_mut()?.group;
        let message = group
            .create_message(&self.provider, &self.identity.signer, plaintext)
            .map_err(ActorError::mls)?;
        Ok(message.tls_serialize_detached()?)
    }

    /// Authenticates and decrypts one serialized MLS application message.
    /// Processing updates local receive state, so the driver should filter
    /// duplicate deliveries before calling this method.
    ///
    /// Fails without a group, for malformed or non-application messages, or
    /// when OpenMLS cannot authenticate or decrypt the message.
    pub(crate) fn decrypt(&mut self, ciphertext: &[u8]) -> Result<Vec<u8>, ActorError> {
        let group = &mut self.membership.session_mut()?.group;
        let message = MlsMessageIn::tls_deserialize_exact(ciphertext)?
            .try_into_protocol_message()
            .map_err(|_| ActorError::UnexpectedMessageType)?;
        let processed = group
            .process_message(&self.provider, message)
            .map_err(ActorError::mls)?;
        match processed.into_content() {
            ProcessedMessageContent::ApplicationMessage(message) => Ok(message.into_bytes()),
            _ => Err(ActorError::UnexpectedMessageType),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_agreement(actors: &[&Actor], epoch: u64) -> Result<(), ActorError> {
        let reference = actors[0].group()?;
        for actor in actors {
            let group = actor.group()?;
            assert!(group.is_active());
            assert_eq!(group.group_id(), reference.group_id());
            assert_eq!(group.epoch().as_u64(), epoch);
            assert!(
                group.epoch_authenticator().as_slice()
                    == reference.epoch_authenticator().as_slice()
            );
            assert_eq!(group.members().count(), actors.len());
            for expected in actors {
                let binding = expected.credential();
                assert!(group.members().any(|member| {
                    member.credential == binding.credential
                        && member.signature_key == binding.signature_key.as_slice()
                }));
            }
        }
        Ok(())
    }

    fn alice_and_bob() -> Result<(Actor, Actor), ActorError> {
        let mut alice = Actor::new("alice")?;
        let mut bob = Actor::new("bob")?;
        let group_id = alice.create_group()?.group_id().clone();
        let add = alice.prepare_add(bob.key_package()?, bob.credential())?;
        alice.apply_own_commit(&add.commit)?;
        bob.join(&add.welcome, &group_id, alice.credential())?;
        assert_eq!(bob.group()?.group_id(), &group_id);
        assert_agreement(&[&alice, &bob], 1)?;
        Ok((alice, bob))
    }

    fn add_charlie(alice: &mut Actor, bob: &mut Actor) -> Result<Actor, ActorError> {
        let mut charlie = Actor::new("charlie")?;
        let add = alice.prepare_add(charlie.key_package()?, charlie.credential())?;
        alice.apply_own_commit(&add.commit)?;
        bob.apply_commit(&add.commit)?;
        charlie.join(&add.welcome, alice.group()?.group_id(), alice.credential())?;
        assert_agreement(&[alice, bob, &charlie], 2)?;
        Ok(charlie)
    }

    // Hold back Charlie's delivery so he still has the full epoch 2 state.
    fn remove_while_offline() -> Result<(Actor, Actor, Actor, PreparedRemove), ActorError> {
        let (mut alice, mut bob) = alice_and_bob()?;
        let charlie = add_charlie(&mut alice, &mut bob)?;
        let remove = alice.prepare_remove(charlie.credential())?;
        assert_agreement(&[&alice, &bob, &charlie], 2)?;
        alice.apply_own_commit(remove.as_commit())?;
        bob.apply_commit(remove.as_commit())?;
        assert_agreement(&[&alice, &bob], 3)?;
        assert_eq!(charlie.group()?.epoch().as_u64(), 2);
        Ok((alice, bob, charlie, remove))
    }

    #[test]
    fn discarded_add_cannot_be_merged_and_can_be_reprepared() -> Result<(), ActorError> {
        let (mut alice, bob) = alice_and_bob()?;
        let charlie = Actor::new("charlie")?;
        let lost = alice.prepare_add(charlie.key_package()?, charlie.credential())?;
        alice.discard_pending_commit()?;
        assert!(matches!(
            alice.apply_own_commit(&lost.commit),
            Err(ActorError::NoPendingCommit)
        ));
        assert_agreement(&[&alice, &bob], 1)?;
        alice.prepare_add(charlie.key_package()?, charlie.credential())?;
        Ok(())
    }

    #[test]
    fn self_update_advances_epoch_without_changing_membership() -> Result<(), ActorError> {
        let (mut alice, mut bob) = alice_and_bob()?;
        let group_id = alice.group()?.group_id().clone();
        let update = bob.prepare_self_update()?;
        assert_agreement(&[&alice, &bob], 1)?;

        bob.apply_own_commit(&update)?;
        assert_eq!(alice.group()?.epoch().as_u64(), 1);
        assert!(
            alice.group()?.epoch_authenticator().as_slice()
                != bob.group()?.epoch_authenticator().as_slice()
        );
        alice.apply_commit(&update)?;
        assert_eq!(alice.group()?.group_id(), &group_id);
        assert_agreement(&[&alice, &bob], 2)?;

        assert_eq!(alice.decrypt(&bob.encrypt(b"updated")?)?, b"updated");
        assert_eq!(bob.decrypt(&alice.encrypt(b"reply")?)?, b"reply");
        Ok(())
    }

    #[test]
    fn self_update_requires_membership_and_preserves_pending_commit() -> Result<(), ActorError> {
        let mut alice = Actor::new("alice")?;
        assert!(matches!(
            alice.prepare_self_update(),
            Err(ActorError::NotJoined)
        ));
        alice.create_group()?;
        let bob = Actor::new("bob")?;
        let add = alice.prepare_add(bob.key_package()?, bob.credential())?;
        assert!(matches!(
            alice.prepare_self_update(),
            Err(ActorError::CommitAlreadyPending)
        ));
        alice.apply_own_commit(&add.commit)?;
        assert_eq!(alice.group()?.members().count(), 2);
        Ok(())
    }

    #[test]
    fn charlie_cannot_decrypt_before_joining_but_can_read_current_messages()
    -> Result<(), ActorError> {
        let (mut alice, mut bob) = alice_and_bob()?;
        let earlier = alice.encrypt(b"before")?;
        assert_eq!(bob.decrypt(&earlier)?, b"before");

        let mut charlie = add_charlie(&mut alice, &mut bob)?;
        assert!(matches!(charlie.decrypt(&earlier), Err(ActorError::Mls(_))));
        let current = alice.encrypt(b"during")?;
        assert_eq!(bob.decrypt(&current)?, b"during");
        assert_eq!(charlie.decrypt(&current)?, b"during");
        Ok(())
    }

    #[test]
    fn pre_removal_state_cannot_decrypt_fresh_messages() -> Result<(), ActorError> {
        let (mut alice, mut bob, mut charlie, _) = remove_while_offline()?;
        let fresh = alice.encrypt(b"after")?;
        assert_eq!(bob.decrypt(&fresh)?, b"after");
        assert!(matches!(charlie.decrypt(&fresh), Err(ActorError::Mls(_))));
        Ok(())
    }

    #[test]
    fn applying_own_removal_retires_the_session() -> Result<(), ActorError> {
        let (_, _, mut charlie, remove) = remove_while_offline()?;
        charlie.apply_commit(remove.as_commit())?;
        assert!(matches!(charlie.group(), Err(ActorError::NotJoined)));
        assert!(matches!(
            charlie.encrypt(b"after"),
            Err(ActorError::NotJoined)
        ));
        Ok(())
    }

    #[test]
    fn rejects_removing_a_nonmember() -> Result<(), ActorError> {
        let (mut alice, bob) = alice_and_bob()?;
        let charlie = Actor::new("charlie")?;
        assert!(matches!(
            alice.prepare_remove(charlie.credential()),
            Err(ActorError::NotMember)
        ));
        assert_agreement(&[&alice, &bob], 1)
    }

    #[test]
    fn removal_requires_the_members_signing_key() -> Result<(), ActorError> {
        let (mut alice, bob) = alice_and_bob()?;
        let other_bob = Actor::new("bob")?;
        assert!(matches!(
            alice.prepare_remove(other_bob.credential()),
            Err(ActorError::UnexpectedCredential | ActorError::NotMember)
        ));
        alice.prepare_remove(bob.credential())?;
        Ok(())
    }

    #[test]
    fn apply_commit_rejects_application_data() -> Result<(), ActorError> {
        let (mut alice, mut bob) = alice_and_bob()?;
        let message = alice.encrypt(b"application")?;
        assert!(matches!(
            bob.apply_commit(&message),
            Err(ActorError::UnexpectedMessageType)
        ));
        assert_agreement(&[&alice, &bob], 1)
    }

    #[test]
    fn bob_joins_and_decrypts_alices_message() -> Result<(), Box<dyn Error>> {
        let mut alice = Actor::new("alice")?;
        let mut bob = Actor::new("bob")?;
        let group_id = alice.create_group()?.group_id().clone();
        let add = alice.prepare_add(bob.key_package()?, bob.credential())?;

        assert!(matches!(
            alice.apply_own_commit(&add.welcome),
            Err(ActorError::CommitMismatch)
        ));
        assert_eq!(alice.group()?.epoch().as_u64(), 0);
        assert_eq!(alice.group()?.members().count(), 1);
        alice.apply_own_commit(&add.commit)?;
        bob.join(&add.welcome, &group_id, alice.credential())?;

        assert_eq!(alice.group()?.group_id(), &group_id);
        assert_agreement(&[&alice, &bob], 1)?;

        let ciphertext = alice.encrypt(b"Hello, Bob!")?;
        assert_eq!(bob.decrypt(&ciphertext)?, b"Hello, Bob!");
        assert_eq!(alice.group()?.epoch().as_u64(), 1);
        assert_eq!(bob.group()?.epoch().as_u64(), 1);
        Ok(())
    }

    #[test]
    fn rejects_invalid_membership_transitions() -> Result<(), ActorError> {
        let mut alice = Actor::new("alice")?;
        assert!(matches!(
            alice.encrypt(b"hello"),
            Err(ActorError::NotJoined)
        ));
        alice.create_group()?;
        assert!(matches!(
            alice.create_group(),
            Err(ActorError::AlreadyJoined)
        ));
        assert!(matches!(
            alice.apply_own_commit(&[]),
            Err(ActorError::NoPendingCommit)
        ));
        assert_eq!(alice.group()?.epoch().as_u64(), 0);
        Ok(())
    }

    #[test]
    fn rejected_adds_preserve_the_original_submission() -> Result<(), ActorError> {
        let mut alice = Actor::new("alice")?;
        let bob = Actor::new("bob")?;
        let charlie = Actor::new("charlie")?;
        alice.create_group()?;
        assert!(matches!(
            alice.prepare_add(bob.key_package()?, charlie.credential()),
            Err(ActorError::UnexpectedCredential)
        ));
        let add = alice.prepare_add(bob.key_package()?, bob.credential())?;
        assert!(matches!(
            alice.prepare_add(charlie.key_package()?, charlie.credential()),
            Err(ActorError::CommitAlreadyPending)
        ));
        alice.apply_own_commit(&add.commit)?;
        assert!(matches!(
            alice.apply_own_commit(&add.commit),
            Err(ActorError::NoPendingCommit)
        ));
        assert_eq!(alice.group()?.epoch().as_u64(), 1);
        Ok(())
    }

    #[test]
    fn alice_creates_group_at_epoch_zero() -> Result<(), Box<dyn Error>> {
        let mut alice = Actor::new("alice")?;
        let public_key = alice.identity.signer.public().to_vec();
        let group = alice.create_group()?;

        assert!(group.is_active());
        assert_eq!(group.epoch().as_u64(), 0);
        let mut members = group.members();
        let member = members.next().expect("Alice should be in the group");
        assert_eq!(member.credential.serialized_content(), b"alice");
        assert_eq!(member.signature_key, public_key);
        assert!(members.next().is_none());
        Ok(())
    }
}
