//! Single-group, synchronous admission. The driver supplies trusted routing
//! metadata and controls arrival order. Only actors interpret the MLS bytes.

use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
#[cfg_attr(test, derive(serde::Serialize, serde::Deserialize))]
pub(crate) enum Device {
    Alice,
    Bob,
    Charlie,
}

/// Keep an Add's Welcome attached to its candidate until admission.
#[cfg_attr(test, derive(serde::Serialize, serde::Deserialize, PartialEq))]
pub(crate) enum Change {
    Add { joiner: Device, welcome: Vec<u8> },
    Remove(Device),
    SelfUpdate,
}

#[cfg_attr(test, derive(serde::Serialize, serde::Deserialize, PartialEq))]
pub(crate) struct Candidate {
    pub sender: Device,
    pub base_epoch: u64,
    pub commit: Vec<u8>,
    pub change: Change,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Rejection {
    Stale,
    Ahead,
    InvalidMembership,
}

/// The driver delivers the Commit to the old roster, including the author.
/// Only a winning Add produces a separate delivery for the new member.
pub(crate) struct Accepted {
    pub recipients: BTreeSet<Device>,
    pub commit: Vec<u8>,
    pub welcome: Option<(Device, Vec<u8>)>,
}

pub(crate) struct Relay {
    pub(crate) epoch: u64,
    members: BTreeSet<Device>,
}

impl Relay {
    pub(crate) fn new(creator: Device) -> Self {
        Self {
            epoch: 0,
            members: BTreeSet::from([creator]),
        }
    }

    /// First eligible submission wins. Rejection consumes the candidate
    /// without releasing any payload or changing the projection.
    pub(crate) fn submit(&mut self, candidate: Candidate) -> Result<Accepted, Rejection> {
        use std::cmp::Ordering;
        match candidate.base_epoch.cmp(&self.epoch) {
            Ordering::Less => return Err(Rejection::Stale),
            Ordering::Greater => return Err(Rejection::Ahead),
            Ordering::Equal => {}
        }
        if !self.members.contains(&candidate.sender) {
            return Err(Rejection::InvalidMembership);
        }
        let recipients = self.members.clone();
        let welcome = match candidate.change {
            Change::Add { joiner, welcome } if self.members.insert(joiner) => {
                Some((joiner, welcome))
            }
            Change::Remove(target)
                if target != candidate.sender && self.members.remove(&target) =>
            {
                None
            }
            Change::SelfUpdate => None,
            _ => return Err(Rejection::InvalidMembership),
        };
        self.epoch += 1;
        Ok(Accepted {
            recipients,
            commit: candidate.commit,
            welcome,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{Device::*, *};

    fn update(sender: Device, base_epoch: u64) -> Candidate {
        Candidate {
            sender,
            base_epoch,
            commit: vec![1],
            change: Change::SelfUpdate,
        }
    }

    #[test]
    fn only_winning_add_releases_its_welcome() {
        let mut relay = Relay::new(Alice);
        let add = |epoch, welcome| Candidate {
            change: Change::Add {
                joiner: Bob,
                welcome: vec![welcome],
            },
            ..update(Alice, epoch)
        };
        let winner = relay.submit(update(Alice, 0)).unwrap();
        assert!(winner.welcome.is_none());
        assert_eq!(winner.commit, vec![1]);
        assert!(matches!(relay.submit(add(0, 2)), Err(Rejection::Stale)));
        assert_eq!(relay.epoch, 1);
        let retry = relay.submit(add(1, 3)).unwrap();
        assert_eq!(retry.recipients, BTreeSet::from([Alice]));
        assert_eq!(retry.welcome, Some((Bob, vec![3])));
        assert!(matches!(
            relay.submit(update(Alice, 1)),
            Err(Rejection::Stale)
        ));
        let removal = relay
            .submit(Candidate {
                change: Change::Remove(Bob),
                ..update(Alice, 2)
            })
            .unwrap();
        assert_eq!(removal.recipients, BTreeSet::from([Alice, Bob]));
        assert!(matches!(
            relay.submit(update(Bob, 3)),
            Err(Rejection::InvalidMembership)
        ));
    }

    #[test]
    fn rejected_submissions_leave_epoch_available() {
        let mut relay = Relay::new(Alice);
        assert!(matches!(
            relay.submit(update(Alice, 1)),
            Err(Rejection::Ahead)
        ));
        assert!(matches!(
            relay.submit(update(Charlie, 0)),
            Err(Rejection::InvalidMembership)
        ));
        assert!(relay.submit(update(Alice, 0)).is_ok());
    }
}
