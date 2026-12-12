//! Pending work is reconstructed from each recipient's durable prefix. A
//! missing acknowledgment leaves the same row eligible on the next tick.

use super::{Delivery, Device, Relay, Result};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};

pub(crate) enum DeliveryEvent {
    Attempted,
    Dropped,
    Applied,
    Blocked,
    Duplicate,
    AckLost,
}

impl DeliveryEvent {
    fn name(self) -> &'static str {
        match self {
            Self::Attempted => "attempted",
            Self::Dropped => "dropped",
            Self::Applied => "applied",
            Self::Blocked => "blocked",
            Self::Duplicate => "duplicate",
            Self::AckLost => "ack_lost",
        }
    }
}

/// Admission-only databases have no recipient metadata on their events.
/// Both columns are added in the caller's transaction.
pub(super) fn upgrade_events(tx: &Transaction<'_>) -> Result<()> {
    let legacy: bool = tx.query_row(
        "SELECT NOT EXISTS (SELECT 1 FROM pragma_table_info('events') WHERE name = 'recipient')",
        [],
        |row| row.get(0),
    )?;
    if legacy {
        tx.execute_batch(
            "ALTER TABLE events ADD COLUMN recipient TEXT;
             ALTER TABLE events ADD COLUMN position INTEGER;",
        )?;
    }
    Ok(())
}

impl Relay {
    /// Offset zero selects the earliest unacknowledged row. A link can delay
    /// that row and attempt a later one without consuming either position.
    pub(crate) fn pending(&self, recipient: Device, offset: u64) -> Result<Option<Delivery>> {
        let sequence = self
            .connection
            .query_row(
                "SELECT sequence FROM inbox
             WHERE group_id = ?1 AND recipient = ?2 AND position > coalesce((
                 SELECT position FROM acknowledgments WHERE group_id = ?1 AND recipient = ?2
             ), 0)
             ORDER BY position LIMIT 1 OFFSET ?3",
                params![self.group_id, recipient.identity_name(), offset],
                |row| row.get(0),
            )
            .optional()?;
        sequence
            .map(|seq| self.delivery(seq, recipient))
            .transpose()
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
) -> Result<()> {
    let inserted = connection.execute(
        "INSERT INTO events (tick, kind, group_id, sender, submission_id, recipient, position)
         SELECT ?1, ?2, group_id, sender, submission_id, recipient, position
         FROM inbox JOIN submissions USING (group_id, sequence)
         WHERE group_id = ?3 AND recipient = ?4 AND position = ?5",
        params![tick, kind, group, recipient.identity_name(), position],
    )?;
    if inserted != 1 {
        return Err("unknown inbox position".into());
    }
    Ok(())
}
