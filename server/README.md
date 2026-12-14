# MLS Relay Lab server

The Rust binary runs the [lab](../README.md) as a CLI demo or as a local HTTP
server. Each device has its own OpenMLS state and SQLite database. A separate
relay database records which submissions won and which deliveries each device
still needs to acknowledge.

## Run

Use a Rust toolchain that supports the 2024 edition. Run these commands from
`server/`. Cargo builds the bundled SQLite library, so you'll need a C compiler.

| Command | Behavior |
| --- | --- |
| `cargo run` | Run the 14-tick scenario, print milestones, and exit. |
| `cargo run -- --serve` | Serve the API and debugger at [127.0.0.1:3000](http://127.0.0.1:3000/). |
| `cargo run -- --serve 0` | Pick an available loopback port and print the address. Replace `0` with a specific port to use it instead. |

The CLI and API work without a JavaScript build. To use the browser UI,
[build the debugger](../visualization/README.md#build-and-run).

The scripted relay restart reopens the database within the running process.
Run IDs and scenario progress last only for that process. In an interactive
terminal, press Enter to stop the server and remove temporary run directories.

## Try the API

With the server running on its default port, create a demo in another terminal.

```sh
curl -sS -H 'Content-Type: application/json' -d '{"scenario":"demo"}' http://127.0.0.1:3000/runs
```

Set `run_id` to the returned `runId`, then advance one tick and read its events.

```sh
run_id=1
curl -sS -H 'Content-Type: application/json' -d '{"type":"step"}' "http://127.0.0.1:3000/runs/$run_id/commands"
curl -sS "http://127.0.0.1:3000/runs/$run_id/events"
```

Each successful step returns a snapshot. If the response is lost, check
`GET /runs/{runId}` before stepping again. See the [API reference](../docs/architecture.md#debugger-interface)
for link controls, event pagination, and WebSocket notifications.

## Code and design

- [Scenario](src/scenario.rs) drives the group changes and [scripted faults](src/scenario/scheduler.rs).
- [Relay](src/relay.rs) orders submissions and queues deliveries. See the [ordering proposal](../docs/decisions/0001-single-ordering-authority.md) and [durable queue guide](../docs/durable-queue.md).
- [Actors](src/actor.rs) manage [device and membership state](../docs/decisions/0002-actor-state.md). Their [storage layer](src/actor/storage.rs) commits [MLS changes and inbox progress together](../docs/decisions/0003-actor-storage.md).

## Verify

```sh
cargo fmt --check
cargo test
```
