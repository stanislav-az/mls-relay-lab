//! Commit submission data persisted by actors and consumed by the relay.

#[derive(
    Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, serde::Serialize, serde::Deserialize,
)]
pub(crate) enum Device {
    Alice,
    Bob,
    Charlie,
}

impl Device {
    pub(crate) fn identity_name(self) -> &'static str {
        match self {
            Self::Alice => "alice",
            Self::Bob => "bob",
            Self::Charlie => "charlie",
        }
    }

    pub(crate) fn from_identity(identity: &[u8]) -> Option<Self> {
        [Self::Alice, Self::Bob, Self::Charlie]
            .into_iter()
            .find(|device| device.identity_name().as_bytes() == identity)
    }
}

/// Keep an Add's Welcome attached to its candidate until admission.
#[derive(serde::Serialize, serde::Deserialize, PartialEq)]
pub(crate) enum Change {
    Add { joiner: Device, welcome: Vec<u8> },
    Remove(Device),
    SelfUpdate,
}

#[derive(serde::Serialize, serde::Deserialize, PartialEq)]
pub(crate) struct Candidate {
    pub sender: Device,
    pub base_epoch: u64,
    pub commit: Vec<u8>,
    pub change: Change,
}
