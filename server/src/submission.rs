//! Commit submission data persisted by actors and consumed by the relay.

#[derive(
    Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, serde::Serialize, serde::Deserialize,
)]
pub(crate) enum Device {
    Alice,
    Bob,
    Charlie,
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
