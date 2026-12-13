use super::*;
use futures_util::StreamExt;
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

async fn connect(client: Client, run: &str) -> Socket {
    let url = format!("ws://{}{run}/live", client.0);
    let (socket, response) = timeout(Duration::from_secs(10), connect_async(url))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response.status(), 101);
    socket
}

async fn notice(socket: &mut Socket) -> u64 {
    let message = timeout(Duration::from_secs(10), socket.next())
        .await
        .expect("timed out waiting for cursor")
        .unwrap()
        .unwrap();
    let Message::Text(text) = message else {
        panic!("expected a JSON text frame")
    };
    let value: Value = serde_json::from_str(&text).unwrap();
    let cursor = value["latestEventId"].as_u64().unwrap();
    assert_eq!(
        value,
        json!({"type": "eventsAvailable", "latestEventId": cursor})
    );
    cursor
}

/// Only a rendered event advances the client's cursor. A notice may represent
/// many events or overlap history fetched while the socket was connecting.
async fn append_page(client: Client, run: &str, history: &mut Vec<Value>) {
    let mut cursor = last_rendered(history);
    let page = client
        .get(&format!("{run}/events?after={cursor}&limit=3"))
        .await;
    let events = page["events"].as_array().unwrap();
    assert!(!events.is_empty());
    for event in events {
        let id = event["eventId"].as_u64().unwrap();
        assert!(id > cursor);
        cursor = id;
        history.push(event.clone());
    }
    assert_eq!(page["nextAfter"], cursor);
}

fn last_rendered(history: &[Value]) -> u64 {
    history
        .last()
        .map_or(0, |event| event["eventId"].as_u64().unwrap())
}

async fn catch_up(client: Client, run: &str, history: &mut Vec<Value>, through: u64) {
    while last_rendered(history) < through {
        append_page(client, run, history).await;
    }
}

#[tokio::test]
async fn reconnect_catches_up_across_relay_restart_and_after_completion() {
    let client = Client::start().await;
    let run = client.create().await;
    let mut history = Vec::new();
    let mut socket = connect(client, &run).await;
    assert_eq!(notice(&mut socket).await, 0);
    let first = client.command(&run, STEP).await;
    let cursor = notice(&mut socket).await;
    assert_eq!(first["traceCursor"], cursor);
    catch_up(client, &run, &mut history, cursor).await;
    drop(socket);

    // Advance through the scripted relay restart with no connected client.
    for _ in 2..=8 {
        client.command(&run, STEP).await;
    }
    let mut socket = connect(client, &run).await;
    let missed = notice(&mut socket).await;
    assert!(missed > cursor);
    assert_eq!(client.get(&run).await["traceCursor"], missed);
    // More work arrives while HTTP history is being fetched. A late or
    // duplicate notice must not cause the client to append the same rows.
    append_page(client, &run, &mut history).await;
    assert!(last_rendered(&history) < missed);
    let next = client.command(&run, STEP).await;
    catch_up(client, &run, &mut history, missed).await;
    let live = notice(&mut socket).await;
    assert_eq!(next["traceCursor"], live);
    catch_up(client, &run, &mut history, live).await;
    catch_up(client, &run, &mut history, missed).await;
    drop(socket);

    let mut final_snapshot = next;
    for _ in 10..=14 {
        final_snapshot = client.command(&run, STEP).await;
    }
    let mut late = connect(client, &run).await;
    let end = notice(&mut late).await;
    assert_eq!(final_snapshot["traceCursor"], end);
    catch_up(client, &run, &mut history, end).await;
    let all = client.get(&format!("{run}/events")).await;
    assert_eq!(all["hasMore"], false);
    assert_eq!(all["events"], Value::Array(history));
    assert_eq!(final_snapshot["status"], "completed");
    assert_eq!(client.get(&run).await, final_snapshot);
}

#[tokio::test]
async fn link_changes_notify_multiple_clients_only_for_the_selected_run() {
    let client = Client::start().await;
    let run = client.create().await;
    let other = client.create().await;
    let mut a = connect(client, &run).await;
    let mut b = connect(client, &run).await;
    assert_eq!(notice(&mut a).await, 0);
    assert_eq!(notice(&mut b).await, 0);
    client.command(&other, STEP).await;
    for command in [PAUSE, RESUME] {
        let snapshot = client.command(&run, command).await;
        assert_eq!(snapshot["traceCursor"], notice(&mut a).await);
        assert_eq!(snapshot["traceCursor"], notice(&mut b).await);
    }
}

#[tokio::test]
async fn live_route_rejects_unknown_runs_and_missing_upgrades() {
    let client = Client::start().await;
    let run = client.create().await;
    let error = client.request("GET", &format!("{run}/live"), "", 400).await;
    assert_eq!(error["error"]["code"], "invalid_upgrade");
    let result = timeout(
        Duration::from_secs(10),
        connect_async(format!("ws://{}/runs/0/live", client.0)),
    )
    .await
    .unwrap();
    let Err(tokio_tungstenite::tungstenite::Error::Http(response)) = result else {
        panic!("expected a failed handshake");
    };
    assert_eq!(response.status(), 404);
    let error = client.request("GET", "/runs/0/live", "", 404).await;
    assert_eq!(error["error"]["code"], "run_not_found");
}
