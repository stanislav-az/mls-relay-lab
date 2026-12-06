use std::error::Error;

use openmls::prelude::{BasicCredential, Ciphersuite, CredentialWithKey, MlsGroup};
use openmls_basic_credential::SignatureKeyPair;
use openmls_rust_crypto::OpenMlsRustCrypto;
use openmls_traits::OpenMlsProvider;

const CIPHERSUITE: Ciphersuite = Ciphersuite::MLS_128_DHKEMX25519_AES128GCM_SHA256_Ed25519;

pub(crate) struct Actor {
    provider: OpenMlsRustCrypto,
    signer: SignatureKeyPair,
    credential: CredentialWithKey,
    group: Option<MlsGroup>,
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
}

#[cfg(test)]
mod tests {
    use super::*;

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
