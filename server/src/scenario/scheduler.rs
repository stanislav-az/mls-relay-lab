//! Faults follow protocol milestones, so waiting for a link never shifts a
//! scripted fault onto a different envelope. The run owns all manual pauses.

use super::Phase;
use crate::submission::Device::{self, *};
use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Fault {
    Offline,
    DelayHead,
    DropDelivery,
    DropAck,
}

impl Fault {
    pub fn name(self) -> &'static str {
        match self {
            Self::Offline => "offline",
            Self::DelayHead => "delay_head",
            Self::DropDelivery => "drop_delivery",
            Self::DropAck => "drop_ack",
        }
    }
}

#[derive(Default)]
pub(super) struct Scheduler {
    paused: BTreeSet<Device>,
}

impl Scheduler {
    pub fn paused(&self, device: Device) -> bool {
        self.paused.contains(&device)
    }

    pub fn pause(&mut self, device: Device) {
        self.paused.insert(device);
    }

    pub fn resume(&mut self, device: Device) {
        self.paused.remove(&device);
    }

    /// A pause masks the scripted fault. Resuming only removes that override.
    pub fn faults(&self, phase: Phase) -> Vec<(Device, Fault)> {
        use Fault::*;
        use Phase::*;

        let scripted = match phase {
            ResolveRace => Some((Bob, DropAck)),
            SendUpdateMessage => Some((Alice, DropDelivery)),
            AddCharlie | SendGreeting => Some((Charlie, DelayHead)),
            RemoveCharlie | SendFarewell => Some((Charlie, Offline)),
            _ => None,
        };
        let mut faults: Vec<_> = self
            .paused
            .iter()
            .map(|&device| (device, Offline))
            .collect();
        if let Some((device, fault)) = scripted
            && !self.paused.contains(&device)
        {
            faults.push((device, fault));
        }
        faults
    }
}

#[cfg(test)]
mod tests {
    use super::{Fault::*, Phase::*, *};

    #[test]
    fn manual_pauses_mask_faults_and_resume_restores_the_script() {
        let mut scheduler = Scheduler::default();
        scheduler.pause(Charlie);
        scheduler.pause(Bob);
        assert_eq!(
            scheduler.faults(ResolveRace),
            [(Bob, Offline), (Charlie, Offline)]
        );
        assert_eq!(
            scheduler.faults(SendGreeting),
            [(Bob, Offline), (Charlie, Offline)]
        );
        scheduler.resume(Bob);
        scheduler.resume(Charlie);
        assert_eq!(scheduler.faults(ResolveRace), [(Bob, DropAck)]);
        assert_eq!(scheduler.faults(SendGreeting), [(Charlie, DelayHead)]);
        assert_eq!(scheduler.faults(RemoveCharlie), [(Charlie, Offline)]);
        assert!(scheduler.faults(CatchUp).is_empty());
    }
}
