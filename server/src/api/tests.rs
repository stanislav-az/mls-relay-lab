//! Exercise the real HTTP parser, router and JSON boundary over loopback.
mod live;

use super::*;
use serde_json::{Value, json};
use std::{
    io::{Read, Write},
    net::{SocketAddr, TcpStream},
    time::Duration,
};

const STEP: &str = r#"{"type":"step"}"#;
const PAUSE: &str = r#"{"type":"pauseLink","device":"charlie"}"#;
const RESUME: &str = r#"{"type":"resumeLink","device":"charlie"}"#;

#[derive(Clone, Copy)]
struct Client(SocketAddr);

impl Client {
    async fn start() -> Self {
        let listener = listen(0).await.unwrap();
        let addr = listener.local_addr().unwrap();
        assert!(addr.ip().is_loopback());
        tokio::spawn(async move {
            axum::serve(listener, router()).await.unwrap();
        });
        Self(addr)
    }

    async fn request(self, method: &'static str, path: &str, body: &str, status: u16) -> Value {
        let request = format!(
            "{method} {path} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            self.0,
            body.len()
        );
        tokio::task::spawn_blocking(move || {
            let timeout = Duration::from_secs(10);
            let mut socket = TcpStream::connect_timeout(&self.0, timeout).unwrap();
            socket.set_read_timeout(Some(timeout)).unwrap();
            socket.write_all(request.as_bytes()).unwrap();
            let mut response = String::new();
            socket.read_to_string(&mut response).unwrap();
            let (headers, content) = response.split_once("\r\n\r\n").unwrap();
            assert!(
                headers.starts_with(&format!("HTTP/1.1 {status} ")),
                "{headers}"
            );
            assert!(headers.contains("content-type: application/json"));
            assert!(headers.contains("cache-control: no-store"));
            serde_json::from_str(content).unwrap()
        })
        .await
        .unwrap()
    }

    async fn create(self) -> String {
        let created = self
            .request("POST", "/runs", r#"{"scenario":"demo"}"#, 201)
            .await;
        format!("/runs/{}", created["runId"].as_u64().unwrap())
    }

    async fn get(self, path: &str) -> Value {
        self.request("GET", path, "", 200).await
    }

    async fn command(self, run: &str, command: &str) -> Value {
        self.request("POST", &format!("{run}/commands"), command, 200)
            .await
    }
}

#[tokio::test]
async fn http_demo_retains_final_snapshot_and_replays_every_event() {
    let client = Client::start().await;
    let run = client.create().await;
    let mut snapshot = client.get(&run).await;
    assert_eq!(snapshot["tick"], 0);
    assert_eq!(snapshot["traceCursor"], 0);
    assert_eq!(snapshot["scenario"], "demo");
    for tick in 1..=14 {
        snapshot = client.command(&run, STEP).await;
        assert_eq!(snapshot["tick"], tick);
        assert_eq!(snapshot, client.get(&run).await);
    }
    assert_eq!(snapshot["status"], "completed");
    assert_eq!(snapshot["relay"]["epoch"], 4);
    assert_eq!(snapshot["relay"]["members"], json!(["alice", "bob"]));
    assert_eq!(snapshot["authenticatorAgreement"], true);
    for (actor, position) in snapshot["actors"].as_array().unwrap().iter().zip([5, 7, 3]) {
        assert_eq!(actor["appliedThrough"], position);
        assert_eq!(actor["outstanding"], 0);
    }
    for command in [STEP, PAUSE] {
        let error = client
            .request("POST", &format!("{run}/commands"), command, 409)
            .await;
        assert_eq!(error["error"]["code"], "run_finished");
    }
    assert_eq!(client.get(&run).await, snapshot);

    let mut cursor = 0;
    let mut history = Vec::new();
    loop {
        let page = client
            .get(&format!("{run}/events?after={cursor}&limit=5"))
            .await;
        let events = page["events"].as_array().unwrap();
        assert!(!events.is_empty() && events.len() <= 5);
        for event in events {
            let id = event["eventId"].as_u64().unwrap();
            assert!(id > cursor);
            cursor = id;
            history.push(event.clone());
        }
        assert_eq!(page["nextAfter"], cursor);
        if !page["hasMore"].as_bool().unwrap() {
            break;
        }
    }
    assert_eq!(snapshot["traceCursor"], cursor);
    let all = client.get(&format!("{run}/events")).await;
    assert_eq!(all["events"], Value::Array(history));
    assert!(
        all["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["kind"] == "relay_restarted")
    );
    let tail = client.get(&format!("{run}/events?after={cursor}")).await;
    assert_eq!(
        tail,
        json!({"events": [], "hasMore": false, "nextAfter": cursor})
    );
}

#[tokio::test]
async fn link_commands_survive_relay_restart_and_other_runs_are_isolated() {
    let client = Client::start().await;
    let run = client.create().await;
    let other = client.create().await;
    assert_ne!(run, other);
    let untouched = client.get(&other).await;
    let paused = client.command(&run, PAUSE).await;
    assert_eq!(paused["actors"][2]["link"]["paused"], true);
    assert_eq!(paused["tick"], 0);
    assert_eq!(client.command(&run, PAUSE).await, paused);
    for _ in 0..8 {
        client.command(&run, STEP).await;
    }
    let waiting = client.command(&run, STEP).await;
    assert_eq!(waiting["status"], "waiting");
    assert_eq!(waiting["actors"][1]["appliedThrough"], 5);
    assert_eq!(waiting["actors"][2]["outstanding"], 2);
    let resumed = client.command(&run, RESUME).await;
    assert_eq!(resumed["actors"][2]["link"]["paused"], false);
    assert_eq!(resumed["actors"][2]["link"]["fault"], "delay_head");
    assert_eq!(resumed["tick"], waiting["tick"]);
    for _ in 0..3 {
        client.command(&run, STEP).await;
    }
    assert_eq!(client.get(&run).await["actors"][2]["appliedThrough"], 2);
    assert_eq!(client.get(&other).await, untouched);
}

#[tokio::test]
async fn concurrent_steps_each_return_their_own_committed_snapshot() {
    let client = Client::start().await;
    let run = client.create().await;
    let (a, b, c) = tokio::join!(
        client.command(&run, STEP),
        client.command(&run, STEP),
        client.command(&run, STEP),
    );
    let mut results = [a, b, c];
    results.sort_by_key(|snapshot| snapshot["tick"].as_u64().unwrap());
    assert_eq!(
        results
            .each_ref()
            .map(|value| value["tick"].as_u64().unwrap()),
        [1, 2, 3]
    );
    assert_eq!(results[0]["relay"]["sequence"], 1);
    assert_eq!(results[1]["relay"]["sequence"], 2);
    assert_eq!(results[2]["relay"]["sequence"], 3);
    assert_eq!(client.get(&run).await, results[2]);
}

#[tokio::test]
async fn invalid_input_returns_fixed_json_errors_without_mutating_the_run() {
    let client = Client::start().await;
    let run = client.create().await;
    let original = client.get(&run).await;
    let commands = format!("{run}/commands");
    for (method, path, body, status, code) in [
        (
            "POST",
            "/runs",
            r#"{"scenario":"unknown"}"#,
            400,
            "unknown_scenario",
        ),
        ("POST", "/runs", "{", 400, "invalid_json"),
        (
            "POST",
            &commands,
            r#"{"type":"unknown"}"#,
            422,
            "invalid_json",
        ),
        (
            "POST",
            &commands,
            r#"{"type":"step","extra":"untrusted"}"#,
            422,
            "invalid_json",
        ),
        (
            "POST",
            &commands,
            r#"{"type":"pauseLink","device":"untrusted"}"#,
            400,
            "invalid_device",
        ),
        (
            "POST",
            &commands,
            r#"{"type":"resumeLink"}"#,
            422,
            "invalid_json",
        ),
        ("GET", "/runs/untrusted", "", 400, "invalid_run_id"),
        ("GET", "/runs/0", "", 404, "run_not_found"),
        ("GET", "/unknown", "", 404, "route_not_found"),
        ("GET", "/runs", "", 405, "method_not_allowed"),
    ] {
        let error = client.request(method, path, body, status).await;
        assert_eq!(error, json!({"error":{"code":code}}));
    }
    for query in [
        "limit=0",
        "after=-1",
        "limit=bad",
        "after=1&after=2",
        "extra=1",
    ] {
        let error = client
            .request("GET", &format!("{run}/events?{query}"), "", 400)
            .await;
        assert_eq!(error["error"]["code"], "invalid_page");
    }
    assert_eq!(client.get(&run).await, original);
}
