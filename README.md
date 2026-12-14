# MLS Relay Lab

MLS Relay Lab demonstrates how three devices using Messaging Layer Security (MLS)
stay in sync when messages arrive late, acknowledgments get lost, or the relay
restarts. Alice and Bob submit competing changes to the same group. The relay
accepts Bob's change first. Follow Alice's retry to see how Charlie eventually
joins the group and what happens when Alice removes him while he's offline.

The [Rust server](server/README.md) runs the scenario with OpenMLS and SQLite.
The [TypeScript debugger](visualization/README.md) lets you step through the same
scenario, pause individual links, and inspect each device's progress.

## Run the demo

With Rust and Cargo supporting the 2024 edition, run this from the repository root.

```sh
cd server
cargo run
```

The CLI prints the milestones and exits. At the end, Alice and Bob have reached
epoch 4 and Charlie has processed his removal.

## Explore in the browser

You'll also need Node.js and Yarn 4.19.0. From the repository root, build the
debugger and start the local server.

```sh
cd visualization
yarn install --immutable
yarn build
cd ../server
cargo run -- --serve
```

Open [MLS Relay Lab](http://127.0.0.1:3000/) and select **Step** four times.
Bob has applied a change, but his acknowledgment was lost. Step once more to
see how he handles the duplicate delivery.

## Documentation

- [Architecture](docs/architecture.md) explains the roles of the relay and devices, the scenario, and the debugger API.
- [Durable delivery with SQLite](docs/durable-queue.md) follows a message from admission through retries and recovery.
- [Implementation plan](docs/implementation-plan.md) tracks milestones and lists acceptance scenarios and a browser smoke test.

Licensed under [Apache 2.0](LICENSE).
