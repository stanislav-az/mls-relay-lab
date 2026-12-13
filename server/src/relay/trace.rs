//! The relay owns the run's event ID space. Only immutable routing metadata
//! is joined at read time. Never load MLS payloads into a debugger response.

use super::{Device, Relay, Result, Submission};
use rusqlite::params;
use serde::Serialize;

const MAX_PAGE_SIZE: usize = 100;

/// Fixture observations are separate from transactional admission and ACKs.
/// In particular, failures carry no diagnostic strings from an MLS provider.
pub(crate) enum Observation<'a> {
    LinkPaused(Device),
    LinkResumed(Device),
    Fault(Device, &'static str),
    RelayRestarted,
    ReceiptRecovered(Device, &'a str),
    Waiting,
    Completed,
    Failed,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TracePage {
    pub events: Vec<TraceEvent>,
    pub next_after: u64,
    pub has_more: bool,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TraceEvent {
    pub event_id: u64,
    pub tick: u64,
    pub kind: String,
    pub relay_epoch: u64,
    pub actor: Option<String>,
    pub fault: Option<String>,
    pub sender: Option<String>,
    pub submission_id: Option<String>,
    pub operation: Option<String>,
    pub target: Option<String>,
    pub base_epoch: Option<u64>,
    pub sequence: Option<u64>,
    pub recipient: Option<String>,
    pub position: Option<u64>,
    pub message_kind: Option<String>,
    pub expected_position: Option<u64>,
}

impl Relay {
    pub(crate) fn trace_cursor(&self) -> Result<u64> {
        Ok(self.connection.query_row(
            "SELECT coalesce(max(event_id), 0) FROM events WHERE group_id = ?1",
            [&self.group_id],
            |row| row.get(0),
        )?)
    }

    pub(crate) fn prepared(&self, tick: u64, request: &Submission<'_>) -> Result<()> {
        let (operation, target, _) = request.routing();
        self.connection.execute(
            "INSERT INTO events (tick, kind, group_id, relay_epoch, actor, submission_id,
                                 prepared_epoch, prepared_operation, prepared_target)
             SELECT ?1, 'prepared', group_id, epoch, ?3, ?4, ?5, ?6, ?7
             FROM groups WHERE group_id = ?2
             ON CONFLICT(group_id, actor, submission_id) WHERE kind = 'prepared' DO NOTHING",
            params![
                tick,
                self.group_id,
                request.sender.identity_name(),
                request.id,
                request.base_epoch,
                operation,
                target
            ],
        )?;
        Ok(())
    }

    pub(crate) fn observe(&self, tick: u64, observation: Observation<'_>) -> Result<()> {
        use Observation::*;
        let (kind, actor, fault, receipt) = match observation {
            LinkPaused(device) => ("link_paused", Some(device), None, None),
            LinkResumed(device) => ("link_resumed", Some(device), None, None),
            Fault(device, fault) => ("fault", Some(device), Some(fault), None),
            RelayRestarted => ("relay_restarted", None, None, None),
            ReceiptRecovered(sender, id) => ("receipt_recovered", None, None, Some((sender, id))),
            Waiting => ("waiting", None, None, None),
            Completed => ("completed", None, None, None),
            Failed => ("failed", None, None, None),
        };
        self.connection.execute(
            "INSERT INTO events (tick, kind, group_id, relay_epoch, actor, fault, sender, submission_id)
             SELECT ?1, ?2, group_id, epoch, ?4, ?5, ?6, ?7 FROM groups WHERE group_id = ?3",
            params![tick, kind, self.group_id, actor.map(Device::identity_name), fault,
                    receipt.map(|(sender, _)| sender.identity_name()), receipt.map(|(_, id)| id)],
        )?;
        Ok(())
    }

    /// The cursor is exclusive. One extra row indicates another page without
    /// racing a second query or assuming that event IDs are contiguous.
    pub(crate) fn events(&self, after: u64, limit: usize) -> Result<TracePage> {
        if limit == 0 {
            return Err("event page size must be positive".into());
        }
        let limit = limit.min(MAX_PAGE_SIZE);
        // Any cursor beyond SQLite's largest rowid is already past the tail.
        let lower_bound = i64::try_from(after).unwrap_or(i64::MAX);
        let mut query = self.connection.prepare(
            "SELECT e.event_id, e.tick, e.kind, e.relay_epoch, e.actor, e.fault,
                    CASE WHEN e.kind = 'prepared' THEN e.actor ELSE e.sender END,
                    e.submission_id, coalesce(e.prepared_operation, s.operation),
                    coalesce(e.prepared_target, s.target), coalesce(e.prepared_epoch, s.base_epoch),
                    s.sequence, e.recipient, e.position, i.kind, e.expected_position
             FROM events e
             LEFT JOIN submissions s USING (group_id, sender, submission_id)
             LEFT JOIN recipient_inbox i USING (group_id, recipient, position)
             WHERE e.group_id = ?1 AND e.event_id > ?2
             ORDER BY e.event_id LIMIT ?3",
        )?;
        let mut events = query
            .query_map(params![self.group_id, lower_bound, limit + 1], |row| {
                Ok(TraceEvent {
                    event_id: row.get(0)?,
                    tick: row.get(1)?,
                    kind: row.get(2)?,
                    relay_epoch: row.get(3)?,
                    actor: row.get(4)?,
                    fault: row.get(5)?,
                    sender: row.get(6)?,
                    submission_id: row.get(7)?,
                    operation: row.get(8)?,
                    target: row.get(9)?,
                    base_epoch: row.get(10)?,
                    sequence: row.get(11)?,
                    recipient: row.get(12)?,
                    position: row.get(13)?,
                    message_kind: row.get(14)?,
                    expected_position: row.get(15)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let has_more = events.len() > limit;
        events.truncate(limit);
        Ok(TracePage {
            next_after: events.last().map_or(after, |event| event.event_id),
            events,
            has_more,
        })
    }
}
