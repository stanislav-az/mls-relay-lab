//! One logical tick gives each link one turn in device order. All outstanding
//! work, including retries, comes from SQLite. The harness supplies only the
//! faults for this tick and retains the actors across relay restarts.

use super::{ScenarioResult, scheduler::Fault, submit_application};
use crate::actor::storage::{ActorStore, DeliveryOutcome, Winner};
use crate::relay::{Delivery, DeliveryEvent, Payload, Relay};
use crate::submission::Device::{self, *};
use openmls::prelude::{CredentialWithKey, GroupId};
use std::collections::BTreeMap;

pub(super) type Attempts = BTreeMap<Device, DeliveryOutcome<Option<Vec<u8>>>>;

pub(super) struct Actors {
    pub alice: ActorStore,
    pub bob: ActorStore,
    pub charlie: ActorStore,
    pub identities: BTreeMap<Device, CredentialWithKey>,
}

impl Actors {
    pub fn new(
        group: &GroupId,
        mut alice: ActorStore,
        mut bob: ActorStore,
        mut charlie: ActorStore,
    ) -> ScenarioResult<Self> {
        let mut identities = BTreeMap::new();
        for (device, store) in [
            (Alice, &mut alice),
            (Bob, &mut bob),
            (Charlie, &mut charlie),
        ] {
            identities.insert(
                device,
                store.local(group, |actor| Ok(actor.credential().clone()))?,
            );
        }
        Ok(Self {
            alice,
            bob,
            charlie,
            identities,
        })
    }

    /// The relay holds no transaction while an actor processes a delivery.
    /// A blocked or lost attempt stays pending until a subsequent tick.
    pub fn dispatch(
        &mut self,
        relay: &mut Relay,
        tick: u64,
        faults: &[(Device, Fault)],
    ) -> ScenarioResult<Attempts> {
        let group = GroupId::from_slice(relay.group_id());
        // Recover sends before any recipient takes a turn, regardless of device order.
        for (sender, store) in [
            (Alice, &mut self.alice),
            (Bob, &mut self.bob),
            (Charlie, &mut self.charlie),
        ] {
            if faults.contains(&(sender, Fault::Offline)) {
                continue;
            }
            for application in store.pending_applications(&group)? {
                submit_application(relay, tick, sender, store, &application)?;
            }
        }
        let mut attempts = Attempts::new();
        for (recipient, store) in [
            (Alice, &mut self.alice),
            (Bob, &mut self.bob),
            (Charlie, &mut self.charlie),
        ] {
            if faults.contains(&(recipient, Fault::Offline)) {
                continue;
            }
            let offset = u64::from(faults.contains(&(recipient, Fault::DelayHead)));
            let Some(delivery) = relay.pending(recipient, offset)? else {
                continue;
            };
            relay.record_delivery(tick, &delivery, DeliveryEvent::Attempted)?;
            if faults.contains(&(recipient, Fault::DropDelivery)) {
                relay.record_delivery(tick, &delivery, DeliveryEvent::Dropped)?;
                continue;
            }
            let outcome = receive(store, &group, &delivery, &self.identities[&delivery.sender])?;
            let (event, acknowledgment) = match &outcome {
                DeliveryOutcome::Applied {
                    applied_through, ..
                } => (DeliveryEvent::Applied, Some(*applied_through)),
                DeliveryOutcome::Duplicate { applied_through } => {
                    (DeliveryEvent::Duplicate, Some(*applied_through))
                }
                DeliveryOutcome::Blocked { expected, .. } => (
                    DeliveryEvent::Blocked {
                        expected: *expected,
                    },
                    None,
                ),
            };
            relay.record_delivery(tick, &delivery, event)?;
            if let Some(position) = acknowledgment {
                if faults.contains(&(recipient, Fault::DropAck)) {
                    relay.record_delivery(tick, &delivery, DeliveryEvent::AckLost)?;
                } else {
                    relay.acknowledge(tick, recipient, position)?;
                }
            }
            attempts.insert(recipient, outcome);
        }
        Ok(attempts)
    }
}

/// Plaintext is returned only to the fixture, once, after the actor commits.
fn receive(
    store: &mut ActorStore,
    group: &GroupId,
    delivery: &Delivery,
    sender: &CredentialWithKey,
) -> ScenarioResult<DeliveryOutcome<Option<Vec<u8>>>> {
    let position = delivery.position;
    match &delivery.payload {
        Payload::Commit(commit) => {
            let winner = if delivery.sender == delivery.recipient {
                Winner::Own(commit)
            } else {
                Winner::Peer(commit)
            };
            Ok(store
                .apply_winner(group, position, winner, |_| Ok(()))?
                .map(|()| None))
        }
        Payload::Welcome(welcome) => store.apply(
            group,
            position,
            |actor| {
                actor.join(welcome, group, sender)?;
                Ok(None)
            },
            |_| Ok(()),
        ),
        Payload::Application(ciphertext) => store.apply(
            group,
            position,
            |actor| Ok(Some(actor.decrypt(ciphertext)?)),
            |_| Ok(()),
        ),
    }
}
