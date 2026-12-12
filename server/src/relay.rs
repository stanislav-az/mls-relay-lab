//! SQLite is the ordering authority and durable recipient queue. Only the
//! fixture actors interpret the MLS messages stored in the envelopes.

use crate::submission::{Candidate, Change, Device};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use std::{collections::BTreeSet, error::Error, path::Path, time::Duration};

mod inbox;
pub(crate) use inbox::DeliveryEvent;

type Result<T> = std::result::Result<T, Box<dyn Error>>;

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    Accepted { sequence: u64 },
    Stale,
    Ahead,
    InvalidMembership,
    IdempotencyConflict,
}

pub(crate) struct Submission<'a> {
    id: &'a str,
    sender: Device,
    base_epoch: u64,
    payload: &'a [u8],
    change: Option<&'a Change>,
}

impl<'a> Submission<'a> {
    pub(crate) fn commit(id: &'a str, candidate: &'a Candidate) -> Self {
        Self {
            id,
            sender: candidate.sender,
            base_epoch: candidate.base_epoch,
            payload: &candidate.commit,
            change: Some(&candidate.change),
        }
    }

    pub(crate) fn application(
        id: &'a str,
        sender: Device,
        epoch: u64,
        ciphertext: &'a [u8],
    ) -> Self {
        Self {
            id,
            sender,
            base_epoch: epoch,
            payload: ciphertext,
            change: None,
        }
    }
}

pub(crate) struct Delivery {
    pub position: u64,
    pub sender: Device,
    pub recipient: Device,
    pub payload: Payload,
}

pub(crate) enum Payload {
    Commit(Vec<u8>),
    Welcome(Vec<u8>),
    Application(Vec<u8>),
}

#[derive(PartialEq, Eq)]
enum Checkpoint {
    BeforeCommit,
    BeforeResponse,
}

/// One handle is bound to the fixture's group. All mutable state lives in SQLite.
pub(crate) struct Relay {
    connection: Connection,
    group_id: Vec<u8>,
}

impl Relay {
    pub(crate) fn group_id(&self) -> &[u8] {
        &self.group_id
    }

    pub(crate) fn create(path: &Path, group_id: &[u8], creator: Device) -> Result<Self> {
        let mut relay = Self::connect(Connection::open(path)?, group_id)?;
        let tx = relay
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(include_str!("relay/schema.sql"))?;
        inbox::upgrade_events(&tx)?;
        tx.execute(
            "INSERT INTO groups (group_id, epoch, members) VALUES (?1, 0, ?2)",
            params![group_id, serde_json::to_vec(&[creator])?],
        )?;
        tx.commit()?;
        Ok(relay)
    }

    pub(crate) fn open(path: &Path, group_id: &[u8]) -> Result<Self> {
        let connection =
            Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        connection.query_row(
            "SELECT 1 FROM groups WHERE group_id = ?1",
            [group_id],
            |_| Ok(()),
        )?;
        let mut relay = Self::connect(connection, group_id)?;
        let tx = relay.connection.transaction()?;
        inbox::upgrade_events(&tx)?;
        tx.commit()?;
        Ok(relay)
    }

    fn connect(connection: Connection, group_id: &[u8]) -> Result<Self> {
        connection.pragma_update(None, "foreign_keys", true)?;
        connection.busy_timeout(Duration::from_millis(250))?;
        Ok(Self {
            connection,
            group_id: group_id.to_vec(),
        })
    }

    pub(crate) fn submit(&mut self, tick: u64, request: &Submission<'_>) -> Result<Outcome> {
        self.submit_with_checkpoint(tick, request, |_| Ok(()))
    }

    fn submit_with_checkpoint(
        &mut self,
        tick: u64,
        request: &Submission<'_>,
        checkpoint: impl Fn(Checkpoint) -> Result<()>,
    ) -> Result<Outcome> {
        // Retry the entire decision under the same ID after SQLite's busy
        // timeout. A failure after the commit is an unknown outcome to the caller.
        let mut retries = 3;
        loop {
            let error = match self.admit(tick, request, &checkpoint) {
                Ok(outcome) => return Ok(outcome),
                Err(error) => error,
            };
            let code = error
                .downcast_ref::<rusqlite::Error>()
                .and_then(|e| e.sqlite_error_code());
            if code != Some(rusqlite::ErrorCode::DatabaseBusy) || retries == 0 {
                return Err(error);
            }
            retries -= 1;
        }
    }

    fn admit(
        &mut self,
        tick: u64,
        request: &Submission<'_>,
        checkpoint: &impl Fn(Checkpoint) -> Result<()>,
    ) -> Result<Outcome> {
        let group = &self.group_id;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let sender = request.sender.identity_name();
        let (operation, target, welcome) = match request.change {
            Some(Change::Add { joiner, welcome }) => (
                "add",
                Some(joiner.identity_name()),
                Some(welcome.as_slice()),
            ),
            Some(Change::Remove(target)) => ("remove", Some(target.identity_name()), None),
            Some(Change::SelfUpdate) => ("update", None, None),
            None => ("application", None, None),
        };

        // An epoch beyond SQLite's integer range cannot match a saved request.
        // Compare it as NULL so a reused ID still conflicts before the epoch check.
        let base_epoch = i64::try_from(request.base_epoch).ok();
        let prior = tx
            .query_row(
                "SELECT sequence, base_epoch IS ?4 AND operation = ?5 AND target IS ?6
                    AND payload = ?7 AND welcome IS ?8
             FROM submissions WHERE group_id = ?1 AND sender = ?2 AND submission_id = ?3",
                params![
                    group,
                    sender,
                    request.id,
                    base_epoch,
                    operation,
                    target,
                    request.payload,
                    welcome
                ],
                |row| Ok((row.get::<_, Option<u64>>(0)?, row.get::<_, bool>(1)?)),
            )
            .optional()?;
        if let Some((sequence, identical)) = prior {
            return Ok(match (identical, sequence) {
                (false, _) => Outcome::IdempotencyConflict,
                (true, Some(sequence)) => Outcome::Accepted { sequence },
                (true, None) => Outcome::Stale,
            });
        }

        let (epoch, roster): (u64, Vec<u8>) = tx.query_row(
            "SELECT epoch, members FROM groups WHERE group_id = ?1",
            [group],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let members: BTreeSet<Device> = serde_json::from_slice(&roster)?;
        let outcome = advance_projection(&tx, group, epoch, &members, request)?;
        let (sequence, event) = match outcome {
            Outcome::Accepted { sequence } => (Some(sequence), "admitted"),
            Outcome::Stale => (None, "stale"),
            _ => return Ok(outcome),
        };

        tx.execute(
            "INSERT INTO submissions
             (group_id, sender, submission_id, base_epoch, operation, target, payload, welcome, sequence)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![group, sender, request.id, request.base_epoch, operation, target, request.payload, welcome, sequence],
        )?;
        if let Some(sequence) = sequence {
            enqueue(&tx, group, sequence, request, members)?;
        }
        tx.execute(
            "INSERT INTO events (tick, kind, group_id, sender, submission_id)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![tick, event, group, sender, request.id],
        )?;
        checkpoint(Checkpoint::BeforeCommit)?;
        tx.commit()?;
        checkpoint(Checkpoint::BeforeResponse)?;
        Ok(outcome)
    }

    /// Resolve a committed delivery by sequence. Its position and
    /// payload come from the original routing decision, even after removal.
    pub(crate) fn delivery(&self, sequence: u64, recipient: Device) -> Result<Delivery> {
        let (position, sender, kind, payload): (u64, String, String, Vec<u8>) =
            self.connection.query_row(
                "SELECT position, sender, kind,
                    CASE kind WHEN 'welcome' THEN welcome ELSE payload END
             FROM inbox JOIN submissions USING (group_id, sequence)
             WHERE group_id = ?1 AND sequence = ?2 AND recipient = ?3",
                params![self.group_id, sequence, recipient.identity_name()],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )?;
        Ok(Delivery {
            position,
            sender: Device::from_identity(sender.as_bytes()).ok_or("unknown sender")?,
            recipient,
            payload: match kind.as_str() {
                "commit" => Payload::Commit(payload),
                "welcome" => Payload::Welcome(payload),
                "application" => Payload::Application(payload),
                _ => return Err("unknown inbox message kind".into()),
            },
        })
    }
}

/// Check a new request against the locked projection. Keep the original
/// roster available for the Commit echo and for the removed member.
fn advance_projection(
    tx: &Transaction<'_>,
    group: &[u8],
    epoch: u64,
    members: &BTreeSet<Device>,
    request: &Submission<'_>,
) -> Result<Outcome> {
    use std::cmp::Ordering;
    match request.base_epoch.cmp(&epoch) {
        Ordering::Less => return Ok(Outcome::Stale),
        Ordering::Greater => return Ok(Outcome::Ahead),
        Ordering::Equal => {}
    }
    if !members.contains(&request.sender) {
        return Ok(Outcome::InvalidMembership);
    }
    if let Some(change) = request.change {
        let mut next = members.clone();
        let valid = match change {
            Change::Add { joiner, .. } => next.insert(*joiner),
            Change::Remove(target) => *target != request.sender && next.remove(target),
            Change::SelfUpdate => true,
        };
        if !valid {
            return Ok(Outcome::InvalidMembership);
        }
        tx.execute(
            "UPDATE groups SET epoch = ?2, members = ?3 WHERE group_id = ?1",
            params![group, epoch + 1, serde_json::to_vec(&next)?],
        )?;
    }
    let sequence = tx.query_row(
        "SELECT coalesce(max(sequence), 0) + 1 FROM submissions WHERE group_id = ?1",
        [group],
        |row| row.get(0),
    )?;
    Ok(Outcome::Accepted { sequence })
}

/// All positions are allocated under the admission write lock. Inbox history
/// is retained for the run, including rows for devices that leave the group.
fn enqueue(
    tx: &Transaction<'_>,
    group: &[u8],
    sequence: u64,
    request: &Submission<'_>,
    members: BTreeSet<Device>,
) -> Result<()> {
    let mut insert = tx.prepare(
        "INSERT INTO inbox (group_id, recipient, position, sequence, kind)
         SELECT ?1, ?2, coalesce(max(position), 0) + 1, ?3, ?4
         FROM inbox WHERE group_id = ?1 AND recipient = ?2",
    )?;
    for member in members {
        let kind = match request.change {
            Some(_) => "commit",
            None if member == request.sender => continue,
            None => "application",
        };
        insert.execute(params![group, member.identity_name(), sequence, kind])?;
    }
    if let Some(Change::Add { joiner, .. }) = request.change {
        insert.execute(params![group, joiner.identity_name(), sequence, "welcome"])?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
