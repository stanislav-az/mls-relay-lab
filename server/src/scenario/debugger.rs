//! Browser-safe projections. The run is the only writer to these four stores.
//! An exclusive borrow covers all reads between steps, including the cursor.

use super::{ActorStore, Device, Phase, ScenarioResult, ScenarioRun, Status};
use crate::relay::{Projection, TracePage};
use serde::Serialize;

#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Snapshot {
    pub run_id: u64,
    pub scenario: &'static str,
    pub tick: u64,
    pub phase: Phase,
    pub status: Status,
    pub trace_cursor: u64,
    pub relay: RelaySnapshot,
    pub actors: Vec<ActorSnapshot>,
    pub authenticator_agreement: Option<bool>,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RelaySnapshot {
    pub epoch: u64,
    pub members: Vec<&'static str>,
    pub sequence: u64,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ActorSnapshot {
    pub device: &'static str,
    pub joined: bool,
    pub applied_epoch: Option<u64>,
    pub pending_commit_id: Option<String>,
    pub applied_through: u64,
    pub acknowledged_through: u64,
    pub queued_through: u64,
    pub outstanding: u64,
    pub link: LinkSnapshot,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LinkSnapshot {
    pub online: bool,
    pub paused: bool,
    pub fault: Option<&'static str>,
}

impl ScenarioRun {
    /// Recover the last durable cursor even if a failed step closed the stores.
    pub(crate) fn trace_cursor(&self) -> ScenarioResult<u64> {
        match &self.stores {
            Some((_, relay)) => relay.trace_cursor(),
            None => self.open_relay()?.trace_cursor(),
        }
    }

    pub(crate) fn events(&self, after: u64, limit: usize) -> ScenarioResult<TracePage> {
        match &self.stores {
            Some((_, relay)) => relay.events(after, limit),
            None => self.open_relay()?.events(after, limit),
        }
    }

    pub(crate) fn snapshot(&mut self) -> ScenarioResult<Snapshot> {
        let Projection {
            epoch,
            members,
            sequence,
            trace_cursor,
            inboxes,
        } = match &mut self.stores {
            Some((_, relay)) => relay.projection()?,
            None => self.open_relay()?.projection()?,
        };
        let faults = self.scheduler.faults(self.phase);
        let mut actors = Vec::new();
        let mut reference = None;
        let mut converged = true;
        let mut agree = true;
        for (device, inbox) in inboxes {
            let name = device.identity_name();
            let mut reopened;
            let store = match &mut self.stores {
                Some((stores, _)) => stores.store_mut(device),
                None => {
                    reopened = ActorStore::open_read_only(
                        &self.directory.0.join(format!("{name}.sqlite")),
                    )?;
                    &mut reopened
                }
            };
            let (applied_epoch, applied_through, pending_commit_id) =
                store.inspect(&self.group, |group, cursor, pending| {
                    let applied_epoch = group.map(|group| group.epoch().as_u64());
                    converged &= applied_epoch == members.contains(&device).then_some(epoch);
                    if let Some(group) = group {
                        let authenticator = group.epoch_authenticator().as_slice();
                        let first = reference.get_or_insert_with(|| authenticator.to_vec());
                        agree &= first.as_slice() == authenticator;
                    }
                    (applied_epoch, cursor, pending)
                })?;
            if !(inbox.acknowledged..=inbox.queued).contains(&applied_through) {
                return Err("inconsistent recipient progress".into());
            }
            let fault = faults
                .iter()
                .find(|(link, _)| *link == device)
                .map(|(_, fault)| *fault);
            actors.push(ActorSnapshot {
                device: name,
                joined: applied_epoch.is_some(),
                applied_epoch,
                pending_commit_id,
                applied_through,
                acknowledged_through: inbox.acknowledged,
                queued_through: inbox.queued,
                outstanding: inbox.queued - inbox.acknowledged,
                link: LinkSnapshot {
                    online: fault != Some(super::Offline),
                    paused: self.scheduler.paused(device),
                    fault: fault.map(|fault| fault.name()),
                },
            });
        }
        Ok(Snapshot {
            run_id: self.run_id,
            scenario: "demo",
            tick: self.tick,
            phase: self.phase,
            status: self.status,
            trace_cursor,
            relay: RelaySnapshot {
                epoch,
                members: members.into_iter().map(Device::identity_name).collect(),
                sequence,
            },
            actors,
            authenticator_agreement: converged.then_some(agree),
        })
    }
}
