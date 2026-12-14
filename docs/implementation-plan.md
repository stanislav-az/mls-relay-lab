# MLS Relay Lab implementation plan

The [architecture](architecture.md) defines the delivery contract. Implement the milestones in order so the demo can first prove MLS behavior, then show what the relay and debugger add.

## 1. Prove the MLS flows

- [x] In `server/`, create a deterministic **scenario** with Alice, Bob, and Charlie. Each actor has its own OpenMLS provider state and a fixture credential binding. Keep cryptographic randomness under the library's provider.
- [x] Starting with Alice, add Bob through his KeyPackage and Welcome, exchange encrypted application data, add Charlie, then remove him. Add a self-update Commit for the race scenario.
- [x] Prove that the active actors agree on their epoch and epoch authenticator after each transition and can decrypt application data. Show that Charlie lacks earlier group state on join and cannot decrypt fresh application data created after his removal.
- [x] Spike actor-local OpenMLS storage within a transaction that also records the applied inbox position. Verify pending Commit merge and discard against the selected OpenMLS version before building the durable inbox.

## 2. Build the durable relay

The [durable queue guide](durable-queue.md) explains how `recipient_inbox` serves as the relay's transactional outbox and maps each recovery checkpoint to its expected outcome.

- [x] Implement SQLite admission, recipient queueing, and retry receipts under the [ordering ADR](decisions/0001-single-ordering-authority.md).
- [x] Dispatch pending inbox rows independently per recipient, retry deliveries, and persist cumulative acknowledgments. [Dispatch and recovery tests](../server/src/scenario/tests.rs)
- [x] Exercise the normal SQLite admission path with [reopen tests](../server/src/relay/tests.rs) at checkpoints immediately before commit and after commit but before response or dispatch.
- [x] Drive delay, drop, duplicate, reorder, and offline behavior with a logical clock. Choose scripted barriers for the documented demo so the same scenario produces the same event ordering. Keep cryptographic bytes and wall-clock timings out of comparisons.

## 3. Wire up the debugger

- [x] Expose run commands, snapshots and trace paging through the [loopback HTTP API](architecture.md#debugger-interface).
- [x] Add [WebSocket notifications](architecture.md#live-updates-and-reconnects) for live updates.
- [x] In [the browser debugger](architecture.md#run-the-browser-debugger), render the relay projection, per-actor applied epochs and inbox positions, link state, and a scrollable event timeline. Let the user step the scenario and pause or resume a link.
- [ ] Verify that opening the debugger after a run or disconnecting during a run leads to the same trace and final actor state as watching live.

## Acceptance scenarios

| Scenario | Expected observation |
| --- | --- |
| Happy path | Alice adds Bob, then Charlie. Each joins via his own Welcome, an application message decrypts for the other active actors, and the active actors agree on their epoch authenticator. |
| Competing Commits | With Alice and Bob active at the same epoch, prepare Bob's self-update and Alice's Add for Charlie. Let Bob win. The epoch advances once, Alice applies Bob's Commit, and Charlie receives no Welcome from the losing candidate. Alice retries the Add with a fresh KeyPackage and reaches the next epoch. Repeat with real concurrent submissions to verify uniqueness under contention. |
| Welcome or Commit arrives late | Inject a newer application attempt ahead of Charlie's Welcome or Bob's Commit. The attempt is shown as blocked. After the prerequisite arrives, each actor decrypts the application exactly once at the expected epoch. |
| Removal while offline | Pause Charlie's link, remove him, and send fresh application data. The active actors decrypt it and Charlie receives no corresponding inbox row. After resuming, Charlie receives his removal. In an isolated actor test, verify that a copy of the pre-removal state cannot decrypt the fresh ciphertext. |
| Lost response and restart | Restart the relay after winning admission but before response or dispatch. Retrying the identical request returns the original receipt and sequence. Its Commit and matching Welcome are eventually delivered from the persisted inbox. Reusing the ID with different bytes returns an idempotency conflict. |
| Crash before admission | Stop before the transaction commits. Reopening storage shows the old epoch and no receipt, envelope, or delivery from that attempt. Retrying can then admit the submission once. |
| Lost acknowledgment | Drop Bob's acknowledgment after he applies a Commit. The relay retries that position. Bob acknowledges the duplicate and keeps the original epoch and applied position without reprocessing it. |

## Demo walkthrough

Create a run and add Bob. Prepare Bob's self-update and Alice's Add for Charlie from the same epoch, then step through Bob's winning Commit and Alice's stale outcome. Retry Alice's Add, restart the relay at the post-admission checkpoint, and resume it. Delay Charlie's Welcome while a message attempt arrives, then restore the link and watch Charlie join and decrypt. Finish by removing Charlie and sending once more to the remaining actors.

Run `cargo fmt --check` and `cargo test` from `server/`. From `visualization/`, run `yarn install --immutable`, `yarn check` and `yarn build` with the pinned Yarn toolchain.

### Browser smoke test

1. [Start the debugger](architecture.md#run-the-browser-debugger) and copy the URL containing `?run=` into a second tab. Both tabs should show tick 0 and an empty timeline.
2. Pause Bob in one tab. Both tabs should show his paused link and the new event without advancing the tick. Resume Bob and step through the demo in one tab. Check that the second tab follows.
3. At tick 4 Bob's applied position should be ahead of his ACK. At tick 5 the duplicate should close the gap. Filter by Bob and **Duplicate**, then clear both filters. Check that event IDs decrease from top to bottom with and without filters, including within a single tick.
4. Turn off **Follow latest** in the second tab and scroll down. Step the first tab to tick 8. The second tab should keep the same rows in view while the relay restart appears in the trace. Turn **Follow latest** back on to jump to the newest event at the top.
5. Finish at tick 14. Check that Alice and Bob are in sync at epoch 4, Charlie is removed, and the applied positions are 5, 7 and 3. Reload the second tab. Its event count and highest event ID should match the first tab, **Completed** should be visible at the top, and only **New run** should remain enabled among the run controls.
