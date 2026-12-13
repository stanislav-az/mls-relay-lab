//! Read the routing projection, durable prefixes and trace watermark together.

use super::{Device, Relay, Result};
use rusqlite::params;
use std::collections::BTreeMap;

pub(crate) struct Projection {
    pub epoch: u64,
    pub members: Vec<Device>,
    pub sequence: u64,
    pub trace_cursor: u64,
    pub inboxes: BTreeMap<Device, InboxProgress>,
}

pub(crate) struct InboxProgress {
    pub queued: u64,
    pub acknowledged: u64,
}

impl Relay {
    pub(crate) fn projection(&mut self) -> Result<Projection> {
        let tx = self.connection.transaction()?;
        let (epoch, roster, sequence, trace_cursor): (u64, Vec<u8>, u64, u64) = tx.query_row(
            "SELECT epoch, members,
                    (SELECT coalesce(max(sequence), 0) FROM submissions WHERE group_id = ?1),
                    (SELECT coalesce(max(event_id), 0) FROM events WHERE group_id = ?1)
             FROM groups WHERE group_id = ?1",
            [&self.group_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )?;
        let mut inboxes = BTreeMap::new();
        // Removed devices retain their inbox and may still need a delivery.
        for device in [Device::Alice, Device::Bob, Device::Charlie] {
            let progress = tx.query_row(
                "SELECT coalesce(max(position), 0), coalesce((
                    SELECT position FROM acknowledgments WHERE group_id = ?1 AND recipient = ?2
                 ), 0) FROM recipient_inbox WHERE group_id = ?1 AND recipient = ?2",
                params![self.group_id, device.identity_name()],
                |row| {
                    Ok(InboxProgress {
                        queued: row.get(0)?,
                        acknowledged: row.get(1)?,
                    })
                },
            )?;
            inboxes.insert(device, progress);
        }
        Ok(Projection {
            epoch,
            members: serde_json::from_slice(&roster)?,
            sequence,
            trace_cursor,
            inboxes,
        })
    }
}
