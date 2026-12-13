//! Pending work is reconstructed from each recipient's durable prefix. A
//! missing acknowledgment leaves the same row eligible on the next tick.

use super::{Relay, Result, Submission};
use crate::submission::{Change, Device};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use std::collections::BTreeSet;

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

pub(crate) enum DeliveryEvent {
    Attempted,
    Dropped,
    Applied,
    Blocked { expected: u64 },
    Duplicate,
    AckLost,
}

impl DeliveryEvent {
    fn name(&self) -> &'static str {
        match self {
            Self::Attempted => "attempted",
            Self::Dropped => "dropped",
            Self::Applied => "applied",
            Self::Blocked { .. } => "blocked",
            Self::Duplicate => "duplicate",
            Self::AckLost => "ack_lost",
        }
    }
}

/// All positions are allocated under the admission write lock. Inbox history
/// is retained for the run, including rows for devices that leave the group.
pub(super) fn enqueue(
    tx: &Transaction<'_>,
    group: &[u8],
    sequence: u64,
    request: &Submission<'_>,
    members: BTreeSet<Device>,
) -> Result<()> {
    let mut insert = tx.prepare(
        "INSERT INTO recipient_inbox (group_id, recipient, position, sequence, kind)
         SELECT ?1, ?2, coalesce(max(position), 0) + 1, ?3, ?4
         FROM recipient_inbox WHERE group_id = ?1 AND recipient = ?2",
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

impl Relay {
    /// Resolve a committed delivery by sequence. Its position and
    /// payload come from the original routing decision, even after removal.
    pub(crate) fn delivery(&self, sequence: u64, recipient: Device) -> Result<Delivery> {
        let (position, sender, kind, payload): (u64, String, String, Vec<u8>) =
            self.connection.query_row(
                "SELECT position, sender, kind,
                    CASE kind WHEN 'welcome' THEN welcome ELSE payload END
             FROM recipient_inbox JOIN submissions USING (group_id, sequence)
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

    /// Offset zero selects the earliest unacknowledged row. A link can delay
    /// that row and attempt a later one without consuming either position.
    pub(crate) fn pending(&self, recipient: Device, offset: u64) -> Result<Option<Delivery>> {
        self.pending_sequence(recipient, offset)?
            .map(|seq| self.delivery(seq, recipient))
            .transpose()
    }

    /// Check scheduling prerequisites without reading the MLS message.
    pub(crate) fn has_pending(&self, recipient: Device) -> Result<bool> {
        Ok(self.pending_sequence(recipient, 0)?.is_some())
    }

    fn pending_sequence(&self, recipient: Device, offset: u64) -> Result<Option<u64>> {
        Ok(self
            .connection
            .query_row(
                "SELECT sequence FROM recipient_inbox
             WHERE group_id = ?1 AND recipient = ?2 AND position > coalesce((
                 SELECT position FROM acknowledgments WHERE group_id = ?1 AND recipient = ?2
             ), 0)
             ORDER BY position LIMIT 1 OFFSET ?3",
                params![self.group_id, recipient.identity_name(), offset],
                |row| row.get(0),
            )
            .optional()?)
    }

    pub(crate) fn record_delivery(
        &self,
        tick: u64,
        delivery: &Delivery,
        event: DeliveryEvent,
    ) -> Result<()> {
        record(
            &self.connection,
            &self.group_id,
            tick,
            delivery.recipient,
            delivery.position,
            event.name(),
            match event {
                DeliveryEvent::Blocked { expected } => Some(expected),
                _ => None,
            },
        )
    }

    /// The actor reports its highest contiguous position, which may exceed the
    /// attempted position on redelivery. The inbox foreign key validates it
    /// against this group and recipient, including after a removal.
    pub(crate) fn acknowledge(
        &mut self,
        tick: u64,
        recipient: Device,
        applied_through: u64,
    ) -> Result<bool> {
        if applied_through == 0 {
            return Err("acknowledgment positions start at one".into());
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let advanced = tx.execute(
            "INSERT INTO acknowledgments (group_id, recipient, position) VALUES (?1, ?2, ?3)
             ON CONFLICT(group_id, recipient) DO UPDATE SET position = excluded.position
             WHERE excluded.position > acknowledgments.position",
            params![self.group_id, recipient.identity_name(), applied_through],
        )? == 1;
        if advanced {
            record(
                &tx,
                &self.group_id,
                tick,
                recipient,
                applied_through,
                "acknowledged",
                None,
            )?;
        }
        tx.commit()?;
        Ok(advanced)
    }
}

fn record(
    connection: &Connection,
    group: &[u8],
    tick: u64,
    recipient: Device,
    position: u64,
    kind: &str,
    expected: Option<u64>,
) -> Result<()> {
    let inserted = connection.execute(
        "INSERT INTO events (tick, kind, group_id, sender, submission_id, recipient, position,
                             relay_epoch, expected_position)
         SELECT ?1, ?2, group_id, sender, submission_id, recipient, position, epoch, ?6
         FROM recipient_inbox JOIN submissions USING (group_id, sequence) JOIN groups USING (group_id)
         WHERE group_id = ?3 AND recipient = ?4 AND position = ?5",
        params![tick, kind, group, recipient.identity_name(), position, expected],
    )?;
    if inserted != 1 {
        return Err("unknown inbox position".into());
    }
    Ok(())
}
