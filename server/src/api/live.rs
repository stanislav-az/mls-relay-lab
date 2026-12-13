//! Notification-only sockets. The durable event pages remain authoritative.

use super::{ApiError, RunPath, Runs};
use axum::{
    extract::{
        Path, State,
        ws::{Message, WebSocket, WebSocketUpgrade, rejection::WebSocketUpgradeRejection},
    },
    response::Response,
};
use serde::Serialize;
use std::time::Duration;
use tokio::{sync::watch, time::timeout};

#[derive(Serialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
enum Notification {
    EventsAvailable { latest_event_id: u64 },
}

pub(super) async fn upgrade(
    State(runs): State<Runs>,
    path: RunPath,
    upgrade: Result<WebSocketUpgrade, WebSocketUpgradeRejection>,
) -> Result<Response, ApiError> {
    let Path(id) = path.map_err(|_| ApiError::InvalidRunId)?;
    // Subscribe before sending HTTP 101. A command during the handshake is
    // either covered by the first cursor or wakes the receiver afterwards.
    let updates = runs.get(id).await?.subscribe();
    let upgrade = upgrade.map_err(|_| ApiError::InvalidUpgrade)?;
    Ok(upgrade
        .max_frame_size(4096)
        .max_message_size(4096)
        .on_upgrade(move |socket| notify(socket, updates)))
}

async fn notify(mut socket: WebSocket, mut updates: watch::Receiver<u64>) {
    // Send the current cursor even if the run has finished or is still empty.
    updates.mark_changed();
    loop {
        tokio::select! {
            changed = updates.changed() => {
                if changed.is_err() {
                    return;
                }
                // Release the watch borrow before network I/O. A slow socket
                // holds no run lock and retains at most one pending cursor.
                let latest_event_id = *updates.borrow_and_update();
                let notice = Notification::EventsAvailable { latest_event_id };
                let Ok(json) = serde_json::to_string(&notice) else {
                    return;
                };
                let send = socket.send(Message::Text(json.into()));
                if !matches!(timeout(Duration::from_secs(10), send).await, Ok(Ok(()))) {
                    return;
                }
            }
            incoming = socket.recv() => {
                // Axum handles ping/pong. Commands are accepted only over HTTP.
                if matches!(incoming, None | Some(Err(_) | Ok(Message::Close(_)))) {
                    return;
                }
            }
        }
    }
}
