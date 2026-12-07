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

use std::error::Error;

use openmls::prelude::tls_codec::{Deserialize, Serialize};
use openmls::prelude::{
    BasicCredential, Ciphersuite, CredentialWithKey, GroupId, KeyPackage, MlsGroup,
    MlsGroupJoinConfig, MlsMessageBodyIn, MlsMessageIn, ProcessedMessageContent, StagedWelcome,
};
use openmls_basic_credential::SignatureKeyPair;
use openmls_rust_crypto::OpenMlsRustCrypto;
use openmls_traits::OpenMlsProvider;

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

/// A single device with its own identity and at most one local MLS group.
pub(crate) struct Actor {
    /// Actor-local cryptography, randomness, and in-memory key and group storage.
    provider: OpenMlsRustCrypto,
    /// Private signing key and its public counterpart for this device.
    signer: SignatureKeyPair,
    /// Public identity and verification key registered with the scenario driver.
    credential: CredentialWithKey,
    /// Local group state, absent until creation or successful Welcome processing.
    group: Option<MlsGroup>,
    /// Wire bytes used to match an echo to the pending state held by OpenMLS.
    pending_commit: Option<Vec<u8>>,
}

impl Actor {
    /// Creates an unjoined actor using the UTF-8 bytes of `identity` as its
    /// basic credential. Each call generates fresh keys, even for the same name.
    ///
    /// Returns an error if the signing key cannot be generated or stored.
    pub(crate) fn new(identity: &str) -> Result<Self, Box<dyn Error>> {
        let provider = OpenMlsRustCrypto::default();
        let signer = SignatureKeyPair::new(CIPHERSUITE.signature_algorithm())?;
        signer.store(provider.storage())?;
        let credential = CredentialWithKey {
            credential: BasicCredential::new(identity.as_bytes().to_vec()).into(),
            signature_key: signer.public().to_vec().into(),
        };

        Ok(Self {
            provider,
            signer,
            credential,
            group: None,
            pending_commit: None,
        })
    }

    /// Creates a group at epoch 0 with this actor as its sole member.
    /// Embeds the ratchet tree in future Welcomes so joiners can reconstruct
    /// the group from the Welcome and their local KeyPackage material.
    ///
    /// Fails if the actor already has a group or OpenMLS cannot create one.
    pub(crate) fn create_group(&mut self) -> Result<&MlsGroup, Box<dyn Error>> {
        if self.group.is_some() {
            return Err("actor already belongs to a group".into());
        }

        let group = MlsGroup::builder()
            .ciphersuite(CIPHERSUITE)
            .use_ratchet_tree_extension(true)
            .build(&self.provider, &self.signer, self.credential.clone())?;
        Ok(self.group.insert(group))
    }

    /// Returns the public identity and signing key peers should expect when
    /// checking this actor's KeyPackage or Welcome.
    pub(crate) fn credential(&self) -> &CredentialWithKey {
        &self.credential
    }

    /// Borrows the local group for inspecting its ID, roster, and applied epoch.
    /// Fails if the actor has yet to create or join a group.
    pub(crate) fn group(&self) -> Result<&MlsGroup, Box<dyn Error>> {
        self.group.as_ref().ok_or_else(|| "no active group".into())
    }

    /// Builds a public KeyPackage and stores its private material locally.
    /// Request a fresh package for each Add attempt, even after a lost race.
    ///
    /// Fails if OpenMLS cannot build or store the package.
    pub(crate) fn key_package(&self) -> Result<KeyPackage, Box<dyn Error>> {
        let bundle = KeyPackage::builder().build(
            CIPHERSUITE,
            &self.provider,
            &self.signer,
            self.credential.clone(),
        )?;
        Ok(bundle.key_package().clone())
    }

    /// Stages an Add using the joiner's public `package`. Supply `expected`
    /// independently from the scenario's trusted identity bindings.
    ///
    /// Returns the Commit and Welcome for delivery. The current epoch stays
    /// in effect until [`Self::apply_own_commit`] merges the pending change.
    ///
    /// Fails on a credential or signing key mismatch, missing group, or an
    /// error staging or encoding the messages.
    pub(crate) fn prepare_add(
        &mut self,
        package: KeyPackage,
        expected: &CredentialWithKey,
    ) -> Result<PreparedAdd, Box<dyn Error>> {
        let leaf = package.leaf_node();
        if leaf.credential() != &expected.credential
            || leaf.signature_key() != &expected.signature_key
        {
            return Err("unexpected KeyPackage identity".into());
        }
        let group = self.group.as_mut().ok_or("no active group")?;
        let (commit, welcome, _) = group.add_members(&self.provider, &self.signer, &[package])?;
        let add = PreparedAdd {
            commit: commit.tls_serialize_detached()?,
            welcome: welcome.tls_serialize_detached()?,
        };
        self.pending_commit = Some(add.commit.clone());
        Ok(add)
    }

    /// Merges this actor's pending Commit and advances its local epoch.
    /// The driver supplies the exact bytes of the accepted Commit as `echo`.
    ///
    /// A missing or mismatched echo leaves the pending change intact. Also
    /// fails if the group is absent or OpenMLS cannot merge the change.
    pub(crate) fn apply_own_commit(&mut self, echo: &[u8]) -> Result<(), Box<dyn Error>> {
        if self.pending_commit.as_deref() != Some(echo) {
            return Err("echo does not match the pending Commit".into());
        }
        let group = self.group.as_mut().ok_or("no active group")?;
        group.merge_pending_commit(&self.provider)?;
        self.pending_commit = None;
        Ok(())
    }

    /// Joins from a serialized Welcome using the private material retained by
    /// [`Self::key_package`]. The driver supplies the expected `group_id` and
    /// `inviter` so the actor can verify both before installing the group.
    ///
    /// Fails if already joined, if the Welcome cannot be decoded or processed,
    /// or if the group ID, sender credential, or sender signing key differs.
    pub(crate) fn join(
        &mut self,
        bytes: &[u8],
        group_id: &GroupId,
        inviter: &CredentialWithKey,
    ) -> Result<(), Box<dyn Error>> {
        if self.group.is_some() {
            return Err("actor already belongs to a group".into());
        }
        let MlsMessageBodyIn::Welcome(welcome) =
            MlsMessageIn::tls_deserialize_exact(bytes)?.extract()
        else {
            return Err("expected a Welcome".into());
        };
        let staged = StagedWelcome::new_from_welcome(
            &self.provider,
            &MlsGroupJoinConfig::default(),
            welcome,
            None,
        )?;
        let sender = staged.welcome_sender()?;
        if staged.group_context().group_id() != group_id
            || sender.credential() != &inviter.credential
            || sender.signature_key() != &inviter.signature_key
        {
            return Err("unexpected group or Welcome sender".into());
        }
        self.group = Some(staged.into_group(&self.provider)?);
        Ok(())
    }

    /// Encrypts application bytes at the applied epoch and returns a serialized
    /// MLS message for the other members. Sending advances the sender's message
    /// ratchet within the same epoch.
    ///
    /// Fails without a group or if OpenMLS cannot create or encode the message.
    pub(crate) fn encrypt(&mut self, plaintext: &[u8]) -> Result<Vec<u8>, Box<dyn Error>> {
        let group = self.group.as_mut().ok_or("no active group")?;
        let message = group.create_message(&self.provider, &self.signer, plaintext)?;
        Ok(message.tls_serialize_detached()?)
    }

    /// Authenticates and decrypts one serialized MLS application message.
    /// Processing updates local receive state, so the driver should filter
    /// duplicate deliveries before calling this method.
    ///
    /// Fails without a group, for malformed or non-application messages, or
    /// when OpenMLS cannot authenticate or decrypt the message.
    pub(crate) fn decrypt(&mut self, bytes: &[u8]) -> Result<Vec<u8>, Box<dyn Error>> {
        let group = self.group.as_mut().ok_or("no active group")?;
        let message = MlsMessageIn::tls_deserialize_exact(bytes)?.try_into_protocol_message()?;
        let processed = group.process_message(&self.provider, message)?;
        match processed.into_content() {
            ProcessedMessageContent::ApplicationMessage(message) => Ok(message.into_bytes()),
            _ => Err("expected an application message".into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bob_joins_and_decrypts_alices_message() -> Result<(), Box<dyn Error>> {
        let mut alice = Actor::new("alice")?;
        let mut bob = Actor::new("bob")?;
        let group_id = alice.create_group()?.group_id().clone();
        let add = alice.prepare_add(bob.key_package()?, bob.credential())?;

        assert!(alice.apply_own_commit(&add.welcome).is_err());
        assert_eq!(alice.group()?.epoch().as_u64(), 0);
        assert_eq!(alice.group()?.members().count(), 1);
        alice.apply_own_commit(&add.commit)?;
        bob.join(&add.welcome, &group_id, alice.credential())?;

        for group in [alice.group()?, bob.group()?] {
            assert_eq!(group.group_id(), &group_id);
            assert_eq!(group.epoch().as_u64(), 1);
            assert_eq!(group.members().count(), 2);
        }
        assert!(
            alice.group()?.epoch_authenticator().as_slice()
                == bob.group()?.epoch_authenticator().as_slice()
        );

        let ciphertext = alice.encrypt(b"Hello, Bob!")?;
        assert_eq!(bob.decrypt(&ciphertext)?, b"Hello, Bob!");
        assert_eq!(alice.group()?.epoch().as_u64(), 1);
        assert_eq!(bob.group()?.epoch().as_u64(), 1);
        Ok(())
    }

    #[test]
    fn alice_creates_group_at_epoch_zero() -> Result<(), Box<dyn Error>> {
        let mut alice = Actor::new("alice")?;
        let public_key = alice.signer.public().to_vec();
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
