use std::error::Error;

use openmls::prelude::tls_codec::{Deserialize, Serialize};
use openmls::prelude::{
    BasicCredential, Ciphersuite, CredentialWithKey, GroupId, KeyPackage, MlsGroup,
    MlsGroupJoinConfig, MlsMessageBodyIn, MlsMessageIn, ProcessedMessageContent, StagedWelcome,
};
use openmls_basic_credential::SignatureKeyPair;
use openmls_rust_crypto::OpenMlsRustCrypto;
use openmls_traits::OpenMlsProvider;

const CIPHERSUITE: Ciphersuite = Ciphersuite::MLS_128_DHKEMX25519_AES128GCM_SHA256_Ed25519;

pub(crate) struct PreparedAdd {
    pub commit: Vec<u8>,
    pub welcome: Vec<u8>,
}

pub(crate) struct Actor {
    provider: OpenMlsRustCrypto,
    signer: SignatureKeyPair,
    credential: CredentialWithKey,
    group: Option<MlsGroup>,
    pending_commit: Option<Vec<u8>>,
}

impl Actor {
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

    pub(crate) fn credential(&self) -> &CredentialWithKey {
        &self.credential
    }

    pub(crate) fn group(&self) -> Result<&MlsGroup, Box<dyn Error>> {
        self.group.as_ref().ok_or_else(|| "no active group".into())
    }

    pub(crate) fn key_package(&self) -> Result<KeyPackage, Box<dyn Error>> {
        let bundle = KeyPackage::builder().build(
            CIPHERSUITE,
            &self.provider,
            &self.signer,
            self.credential.clone(),
        )?;
        Ok(bundle.key_package().clone())
    }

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

    pub(crate) fn apply_own_commit(&mut self, echo: &[u8]) -> Result<(), Box<dyn Error>> {
        if self.pending_commit.as_deref() != Some(echo) {
            return Err("echo does not match the pending Commit".into());
        }
        let group = self.group.as_mut().ok_or("no active group")?;
        group.merge_pending_commit(&self.provider)?;
        self.pending_commit = None;
        Ok(())
    }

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

    pub(crate) fn encrypt(&mut self, plaintext: &[u8]) -> Result<Vec<u8>, Box<dyn Error>> {
        let group = self.group.as_mut().ok_or("no active group")?;
        let message = group.create_message(&self.provider, &self.signer, plaintext)?;
        Ok(message.tls_serialize_detached()?)
    }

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
