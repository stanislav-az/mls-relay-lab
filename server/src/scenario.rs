//! Scripted delivery for one group. Submission order is deterministic,
//! while keys and ciphertexts still use the provider's randomness.

pub(crate) mod debugger;
mod dispatch;
mod scheduler;

use crate::actor::ActorError;
use crate::actor::storage::{ActorStore, DeliveryOutcome, PendingApplication};
use crate::relay::{Observation, Outcome, Relay, Submission};
use crate::run_directory::RunDirectory;
use crate::submission::{
    Candidate, Change,
    Device::{self, *},
};
use dispatch::{Actors, Attempts};
use openmls::prelude::{CredentialWithKey, GroupId};
use scheduler::{Fault::*, Scheduler};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

type ScenarioResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// Each attempt consumes a new KeyPackage, including the losing attempt.
fn invite(
    alice: &mut ActorStore,
    group: &GroupId,
    submission_id: &str,
    joiner: Device,
    actor: &mut ActorStore,
    credential: &CredentialWithKey,
) -> ScenarioResult<Candidate> {
    let package = actor.local(group, |actor| actor.key_package())?;
    alice.prepare(group, submission_id, |alice| {
        let add = alice.prepare_add(package, credential)?;
        Ok((
            add.commit,
            Change::Add {
                joiner,
                welcome: add.welcome,
            },
        ))
    })
}

fn submit_pending(
    relay: &mut Relay,
    tick: u64,
    store: &ActorStore,
    group: &GroupId,
) -> ScenarioResult<Outcome> {
    let (id, candidate) = store.pending_submission(group)?;
    relay.submit(tick, &Submission::commit(&id, &candidate))
}

fn accepted(outcome: Outcome) -> ScenarioResult {
    match outcome {
        Outcome::Accepted { .. } => Ok(()),
        other => Err(format!("unexpected submission outcome {other:?}").into()),
    }
}

/// Only accepted and stale submissions have durable relay receipts. An
/// interrupted submit or cleanup leaves the original request available.
fn submit_application(
    relay: &mut Relay,
    tick: u64,
    sender: Device,
    store: &mut ActorStore,
    application: &PendingApplication,
) -> ScenarioResult<Outcome> {
    let request = Submission::application(
        &application.id,
        sender,
        application.epoch,
        &application.ciphertext,
    );
    let outcome = relay.submit(tick, &request)?;
    match outcome {
        Outcome::Accepted { .. } | Outcome::Stale => {
            store.complete_application(&GroupId::from_slice(relay.group_id()), &application.id)?;
            Ok(outcome)
        }
        other => Err(format!("unexpected application outcome {other:?}").into()),
    }
}

impl Actors {
    fn store_mut(&mut self, device: Device) -> &mut ActorStore {
        match device {
            Alice => &mut self.alice,
            Bob => &mut self.bob,
            Charlie => &mut self.charlie,
        }
    }

    fn send(
        &mut self,
        relay: &mut Relay,
        tick: u64,
        id: &str,
        sender: Device,
        plaintext: &[u8],
    ) -> ScenarioResult<Vec<u8>> {
        let group = GroupId::from_slice(relay.group_id());
        let store = self.store_mut(sender);
        let application = store.prepare_application(&group, id, plaintext)?;
        relay.prepared(
            tick,
            &Submission::application(id, sender, application.epoch, &application.ciphertext),
        )?;
        accepted(submit_application(
            relay,
            tick,
            sender,
            store,
            &application,
        )?)?;
        Ok(application.ciphertext)
    }
}

fn check_message(attempts: &Attempts, recipient: Device, expected: &[u8]) -> ScenarioResult {
    match attempts.get(&recipient) {
        Some(DeliveryOutcome::Applied {
            value: Some(plaintext),
            ..
        }) if plaintext == expected => Ok(()),
        _ => Err("expected one successful application decryption".into()),
    }
}

/// These probes deliver ciphertext outside the inbox to check MLS rejection.
fn expect_rejection(store: &mut ActorStore, group: &GroupId, ciphertext: &[u8]) -> ScenarioResult {
    match store.local(group, |actor| actor.decrypt(ciphertext)) {
        Err(err) if matches!(err.downcast_ref::<ActorError>(), Some(ActorError::Mls(_))) => Ok(()),
        _ => Err("expected MLS to reject ciphertext".into()),
    }
}

fn check_epoch(group_id: &GroupId, epoch: u64, actors: &mut [&mut ActorStore]) -> ScenarioResult {
    let mut reference = None;
    let size = actors.len();
    for store in actors {
        let (valid, authenticator) = store.local(group_id, |actor| {
            let group = actor.group()?;
            Ok((
                group.is_active()
                    && group.epoch().as_u64() == epoch
                    && group.members().count() == size,
                group.epoch_authenticator().as_slice().to_vec(),
            ))
        })?;
        if !valid
            || reference
                .as_ref()
                .is_some_and(|expected| expected != &authenticator)
        {
            return Err("active members disagree on group state".into());
        }
        reference = Some(authenticator);
    }
    Ok(())
}

fn create_actor(directory: &Path, device: Device) -> ScenarioResult<ActorStore> {
    let name = device.identity_name();
    let mut store = ActorStore::open(&directory.join(format!("{name}.sqlite")))?;
    store.create_identity(device)?;
    Ok(store)
}

fn setup(directory: &Path) -> ScenarioResult<(GroupId, Actors, Relay)> {
    let mut alice = create_actor(directory, Alice)?;
    let bob = create_actor(directory, Bob)?;
    let charlie = create_actor(directory, Charlie)?;
    let group = alice.create_group()?;
    alice = alice.reopen()?;
    check_epoch(&group, 0, &mut [&mut alice])?;
    let actors = Actors::new(&group, alice, bob, charlie)?;
    let relay = Relay::create(&directory.join("relay.sqlite"), group.as_slice(), Alice)?;
    Ok((group, actors, relay))
}

const HELLO: &[u8] = b"Hello, Bob!";
const UPDATE_MESSAGE: &[u8] = b"After the update";
const GREETING: &[u8] = b"Hello, Bob and Charlie!";
const FAREWELL: &[u8] = b"Just us again, Bob.";

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Phase {
    AddBob,
    SendHello,
    PrepareRace,
    ResolveRace,
    RetryAck,
    SendUpdateMessage,
    RetryUpdateMessage,
    AddCharlie,
    SendGreeting,
    DeliverWelcome,
    RetryGreeting,
    RemoveCharlie,
    SendFarewell,
    CatchUp,
}

impl Phase {
    /// Local fixture operations (including producing a KeyPackage) do not
    /// require a link. The sender must be online for a direct submission.
    fn sender(self) -> Option<Device> {
        use Phase::*;
        match self {
            AddBob | ResolveRace | AddCharlie | SendGreeting | RemoveCharlie | SendFarewell => {
                Some(Alice)
            }
            PrepareRace | SendUpdateMessage => Some(Bob),
            SendHello | RetryAck | RetryUpdateMessage | DeliverWelcome | RetryGreeting
            | CatchUp => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Status {
    Ready,
    Waiting,
    Completed,
    Failed,
}

/// One step advances the logical clock once, including while a link is paused.
/// Only the current phase's input runs once. Further ticks retry pending work
/// from the stores until the phase's delivery prerequisite is met.
pub(crate) struct ScenarioRun {
    run_id: u64,
    tick: u64,
    phase: Phase,
    started: bool,
    status: Status,
    scheduler: Scheduler,
    group: GroupId,
    first_ciphertext: Option<Vec<u8>>,
    // Recovery checkpoints consume and reopen connections. On failure the
    // files remain available for inspection until the run itself is dropped.
    stores: Option<(Actors, Relay)>,
    directory: RunDirectory,
}

impl ScenarioRun {
    pub(crate) fn new() -> ScenarioResult<Self> {
        static NEXT_RUN: AtomicU64 = AtomicU64::new(1);
        let directory = RunDirectory::new()?;
        let (group, actors, relay) = setup(&directory.0)?;
        Ok(Self {
            run_id: NEXT_RUN.fetch_add(1, Ordering::Relaxed),
            tick: 0,
            phase: Phase::AddBob,
            started: false,
            status: Status::Ready,
            scheduler: Scheduler::default(),
            group,
            first_ciphertext: None,
            stores: Some((actors, relay)),
            directory,
        })
    }

    pub(crate) fn id(&self) -> u64 {
        self.run_id
    }

    pub(crate) fn is_terminal(&self) -> bool {
        matches!(self.status, Status::Completed | Status::Failed)
    }

    fn open_relay(&self) -> ScenarioResult<Relay> {
        Relay::open(
            &self.directory.0.join("relay.sqlite"),
            self.group.as_slice(),
        )
    }

    // Persist the observation first so a failed insert leaves the link unchanged.
    pub(crate) fn pause_link(&mut self, device: Device) -> ScenarioResult {
        if !self.scheduler.paused(device) {
            self.record_link(Observation::LinkPaused(device))?;
            self.scheduler.pause(device);
        }
        Ok(())
    }

    pub(crate) fn resume_link(&mut self, device: Device) -> ScenarioResult {
        if self.scheduler.paused(device) {
            self.record_link(Observation::LinkResumed(device))?;
            self.scheduler.resume(device);
        }
        Ok(())
    }

    fn record_link(&self, observation: Observation<'_>) -> ScenarioResult {
        let (_, relay) = self.stores.as_ref().ok_or("missing scenario stores")?;
        relay.observe(self.tick, observation)
    }

    pub(crate) fn step(&mut self) -> ScenarioResult<Status> {
        if self.is_terminal() {
            return Ok(self.status);
        }
        let (actors, relay) = self.stores.take().ok_or("missing scenario stores")?;
        self.tick += 1;
        let result = self.advance(actors, relay).and_then(|(actors, relay)| {
            match self.status {
                Status::Waiting => relay.observe(self.tick, Observation::Waiting)?,
                Status::Completed => relay.observe(self.tick, Observation::Completed)?,
                _ => {}
            }
            Ok((actors, relay))
        });
        match result {
            Ok(stores) => self.stores = Some(stores),
            Err(error) => {
                self.status = Status::Failed;
                // The event store itself may have caused the failure. Preserve
                // the original error and never put its contents into the log.
                let _ = self
                    .open_relay()
                    .and_then(|relay| relay.observe(self.tick, Observation::Failed));
                return Err(error);
            }
        }
        Ok(self.status)
    }

    fn advance(&mut self, mut actors: Actors, mut relay: Relay) -> ScenarioResult<(Actors, Relay)> {
        use Phase::*;
        let faults = self.scheduler.faults(self.phase);
        let online = |device| !faults.contains(&(device, Offline));
        self.status = Status::Waiting;
        if !self.started && self.phase.sender().is_none_or(online) {
            (actors, relay) = self.prepare(actors, relay)?;
            self.started = true;
        }

        // Hold both echoes behind the race barrier until Alice has submitted
        // her original candidate, even if her link is paused after Bob wins.
        if self.phase == PrepareRace || (self.phase == ResolveRace && !self.started) {
            if self.started {
                self.next(ResolveRace);
            }
            return Ok((actors, relay));
        }

        for &(device, fault) in &faults {
            if !self.scheduler.paused(device) && relay.has_pending(device)? {
                relay.observe(self.tick, Observation::Fault(device, fault.name()))?;
            }
        }
        let attempts = actors.dispatch(&mut relay, self.tick, &faults)?;
        if !self.started {
            return Ok((actors, relay));
        }
        self.check_decryptions(&attempts, &relay)?;
        let caught_up = |device| -> ScenarioResult<bool> { Ok(!relay.has_pending(device)?) };
        let group = &self.group;
        match self.phase {
            AddBob if caught_up(Alice)? && caught_up(Bob)? => {
                check_epoch(group, 1, &mut [&mut actors.alice, &mut actors.bob])?;
                self.next(SendHello);
            }
            SendHello if attempts.contains_key(&Bob) => {
                check_message(&attempts, Bob, HELLO)?;
                self.next(PrepareRace);
            }
            ResolveRace if online(Bob) => {
                if !matches!(attempts.get(&Bob), Some(DeliveryOutcome::Applied { .. })) {
                    return Err("expected Bob to apply his self-update".into());
                }
                actors.bob = actors.bob.reopen()?;
                self.next(RetryAck);
            }
            RetryAck if online(Bob) => {
                if !matches!(attempts.get(&Bob), Some(DeliveryOutcome::Duplicate { .. })) {
                    return Err("expected a duplicate after Bob's lost acknowledgment".into());
                }
                check_epoch(group, 2, &mut [&mut actors.alice, &mut actors.bob])?;
                if !actors.charlie.local(group, |c| {
                    Ok(matches!(c.group(), Err(ActorError::NotJoined)))
                })? {
                    return Err("Charlie joined from a losing Add".into());
                }
                self.next(SendUpdateMessage);
            }
            SendUpdateMessage if online(Alice) => self.next(RetryUpdateMessage),
            RetryUpdateMessage if online(Alice) => {
                check_message(&attempts, Alice, UPDATE_MESSAGE)?;
                self.next(AddCharlie);
            }
            AddCharlie => self.next(SendGreeting),
            SendGreeting if online(Charlie) => {
                if !matches!(
                    attempts.get(&Charlie),
                    Some(DeliveryOutcome::Blocked { .. })
                ) {
                    return Err("expected Charlie to wait for his Welcome".into());
                }
                actors.charlie = actors.charlie.reopen()?;
                self.next(DeliverWelcome);
            }
            DeliverWelcome if online(Charlie) => {
                let first = self
                    .first_ciphertext
                    .take()
                    .ok_or("missing epoch 1 ciphertext")?;
                expect_rejection(&mut actors.charlie, group, &first)?;
                self.next(RetryGreeting);
            }
            RetryGreeting if caught_up(Charlie)? && caught_up(Bob)? => {
                check_epoch(
                    group,
                    3,
                    &mut [&mut actors.alice, &mut actors.bob, &mut actors.charlie],
                )?;
                self.next(RemoveCharlie);
            }
            RemoveCharlie => self.next(SendFarewell),
            SendFarewell => self.next(CatchUp),
            CatchUp if caught_up(Charlie)? && caught_up(Bob)? => {
                check_epoch(group, 4, &mut [&mut actors.alice, &mut actors.bob])?;
                actors.charlie = actors.charlie.reopen()?;
                if actors.charlie.applied_through(group)? != 3
                    || !actors.charlie.local(group, |c| {
                        Ok(matches!(c.group(), Err(ActorError::NotJoined)))
                    })?
                {
                    return Err("Charlie's removal did not survive reopening".into());
                }
                self.status = Status::Completed;
            }
            _ => {}
        }
        Ok((actors, relay))
    }

    fn check_decryptions(&self, attempts: &Attempts, relay: &Relay) -> ScenarioResult {
        use Phase::*;
        // Bob can still be processing the preceding Commit when Alice sends.
        // Validate each decryption on the tick it actually happens, even if
        // another recipient is still paused.
        let check_last = |recipient, expected: &[u8]| -> ScenarioResult {
            if attempts.contains_key(&recipient) && !relay.has_pending(recipient)? {
                check_message(attempts, recipient, expected)?;
            }
            Ok(())
        };
        match self.phase {
            SendGreeting | DeliverWelcome | RetryGreeting => check_last(Bob, GREETING)?,
            SendFarewell | CatchUp => check_last(Bob, FAREWELL)?,
            _ => {}
        }
        if self.phase == RetryGreeting {
            check_last(Charlie, GREETING)?;
        }

        Ok(())
    }

    fn next(&mut self, phase: Phase) {
        self.phase = phase;
        self.started = false;
        self.status = Status::Ready;
    }

    fn prepare(&mut self, mut actors: Actors, mut relay: Relay) -> ScenarioResult<(Actors, Relay)> {
        use Phase::*;
        let group = &self.group;
        let tick = self.tick;
        match self.phase {
            AddBob => {
                let candidate = invite(
                    &mut actors.alice,
                    group,
                    "add-bob",
                    Bob,
                    &mut actors.bob,
                    &actors.identities[&Bob],
                )?;
                relay.prepared(tick, &Submission::commit("add-bob", &candidate))?;
                accepted(submit_pending(&mut relay, tick, &actors.alice, group)?)?;
            }
            SendHello => {
                // Dispatch rediscovers the unsent application after Alice reopens.
                let hello = actors.alice.prepare_application(group, "hello", HELLO)?;
                relay.prepared(
                    tick,
                    &Submission::application(&hello.id, Alice, hello.epoch, &hello.ciphertext),
                )?;
                self.first_ciphertext = Some(hello.ciphertext);
                actors.alice = actors.alice.reopen()?;
            }
            PrepareRace => {
                let candidate = invite(
                    &mut actors.alice,
                    group,
                    "first-add-charlie",
                    Charlie,
                    &mut actors.charlie,
                    &actors.identities[&Charlie],
                )?;
                relay.prepared(tick, &Submission::commit("first-add-charlie", &candidate))?;
                let update = actors.bob.prepare(group, "bob-update", |b| {
                    Ok((b.prepare_self_update()?, Change::SelfUpdate))
                })?;
                relay.prepared(tick, &Submission::commit("bob-update", &update))?;
                accepted(submit_pending(&mut relay, tick, &actors.bob, group)?)?;
            }
            ResolveRace => {
                if submit_pending(&mut relay, tick, &actors.alice, group)? != Outcome::Stale {
                    return Err("expected Bob's self-update to win".into());
                }
                actors.alice = actors.alice.reopen()?;
                actors.bob = actors.bob.reopen()?;
                check_epoch(group, 1, &mut [&mut actors.alice, &mut actors.bob])?;
            }
            SendUpdateMessage => {
                actors.send(&mut relay, tick, "after-update", Bob, UPDATE_MESSAGE)?;
            }
            AddCharlie => {
                let candidate = invite(
                    &mut actors.alice,
                    group,
                    "retry-add-charlie",
                    Charlie,
                    &mut actors.charlie,
                    &actors.identities[&Charlie],
                )?;
                relay.prepared(tick, &Submission::commit("retry-add-charlie", &candidate))?;
                // Lose the response, then recover the receipt with the saved request.
                submit_pending(&mut relay, tick, &actors.alice, group)?;
                drop(relay);
                relay = self.open_relay()?;
                relay.observe(tick, Observation::RelayRestarted)?;
                accepted(submit_pending(&mut relay, tick, &actors.alice, group)?)?;
                relay.observe(
                    tick,
                    Observation::ReceiptRecovered(Alice, "retry-add-charlie"),
                )?;
            }
            SendGreeting => {
                actors.send(&mut relay, tick, "greeting", Alice, GREETING)?;
            }
            RemoveCharlie => {
                let removal = actors.alice.prepare(group, "remove-charlie", |a| {
                    Ok((
                        a.prepare_remove(&actors.identities[&Charlie])?
                            .as_commit()
                            .to_vec(),
                        Change::Remove(Charlie),
                    ))
                })?;
                relay.prepared(tick, &Submission::commit("remove-charlie", &removal))?;
                accepted(submit_pending(&mut relay, tick, &actors.alice, group)?)?;
            }
            SendFarewell => {
                let fresh = actors.send(&mut relay, tick, "farewell", Alice, FAREWELL)?;
                if actors
                    .charlie
                    .local(group, |c| Ok(c.group()?.epoch().as_u64()))?
                    != 3
                {
                    return Err("expected Charlie to lag at epoch 3".into());
                }
                expect_rejection(&mut actors.charlie, group, &fresh)?;
            }
            RetryAck | RetryUpdateMessage | DeliverWelcome | RetryGreeting | CatchUp => {}
        }
        Ok((actors, relay))
    }
}

pub(crate) fn run() -> ScenarioResult {
    let mut run = ScenarioRun::new()?;
    println!("Alice created a group at epoch 0 with one member.");
    loop {
        let phase = run.phase;
        match run.step()? {
            Status::Completed => {
                println!(
                    "Alice and Bob reached epoch 4. Charlie recovered his removal and inbox position 3."
                );
                return Ok(());
            }
            Status::Ready => match phase {
                Phase::SendHello => {
                    println!("Bob joined at epoch 1 and decrypted Alice's message.")
                }
                Phase::RetryUpdateMessage => println!(
                    "Bob acknowledged his duplicate Commit. Alice discarded her stale Add and reached epoch 2."
                ),
                Phase::RetryGreeting => println!(
                    "Charlie's message waited for his Welcome. He joined and decrypted it at epoch 3."
                ),
                _ => {}
            },
            Status::Waiting | Status::Failed => return Err("unexpected stall in CLI demo".into()),
        }
    }
}

#[cfg(test)]
mod tests;
