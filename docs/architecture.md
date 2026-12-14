# MLS Relay Lab architecture

**Status** · The Rust demo runs a scripted three-actor MLS scenario with SQLite-backed actors, atomic relay admission, durable recipient inboxes, and cumulative acknowledgments. The framework-free TypeScript debugger uses the loopback API for stepping, link controls, snapshots, trace paging and WebSocket notifications.

## Run the browser debugger

From the repository root, build the browser modules using the pinned Yarn 4.19.0 toolchain, then start the server.

```sh
cd visualization
yarn install --immutable
yarn check
yarn build
cd ../server
cargo run -- --serve
```

Open [MLS Relay Lab](http://127.0.0.1:3000/). The root page creates a demo at tick zero and puts its ID in the URL. Open the same URL in another tab to follow that run, or choose **New run** to start over. Run IDs are local to this server process.

**Step** advances one tick. Compare the relay roster, epoch and sequence with each device's applied epoch and inbox positions. **ACK** is the prefix confirmed to the relay. **Queued** is the highest position assigned, including acknowledged rows. Hover over the agreement indicator to see what it compares. A manual **Pause** overrides the current scripted fault. **Resume** restores scripted behavior. Neither control advances time.

Try pausing Charlie at tick 7. Step past the relay restart and watch Bob receive the greeting while Charlie's inbox grows. Resume Charlie and step again. Filter the timeline to Charlie and look for the blocked delivery at position 2 while he still needs his Welcome at position 1. Turn off **Follow latest** to inspect earlier rows as new events arrive.

The [asset routes](../server/src/api/assets.rs) serve the HTML, CSS and compiled ES modules on the API's origin. After TypeScript edits, rerun `yarn build` and refresh the browser. Cargo embeds the HTML and CSS, so restart `cargo run -- --serve` after editing either file. The CLI and HTTP API remain usable without a browser build.

## Current implementation

The [scenario driver](../server/src/scenario.rs) controls submission and delivery order. Each [actor](../server/src/actor.rs) has its own OpenMLS provider and a fixture credential bound to its signing key. Each run creates a private temporary directory with one SQLite database per device and a separate relay database. It removes the directory on normal exit. The driver reopens the databases at scripted recovery checkpoints. OpenMLS handles cryptographic randomness.

`ScenarioRun::step()` advances one logical tick. The CLI runs the same 14 steps as an uninterrupted interactive run. A step returns `Ready` when it advances to the next phase or `Waiting` when a prerequisite is still outstanding. Waiting ticks can deliver work to other devices without repeating a submission. The Commit race holds delivery until both candidates have been submitted. Completed and failed runs stop advancing their clocks.

The [scheduler](../server/src/scenario/scheduler.rs) ties scripted faults to phases so that a pause cannot shift a lost ACK or dropped delivery onto another message. The in-process `pause_link` control blocks direct submissions, outbox recovery and deliveries for that device. Local preparation can continue. `resume_link` removes the manual pause and restores any scripted fault, including Charlie's offline interval during removal. Pauses survive reopening the relay. The CLI uses the script without manual overrides.

Alice creates the group and adds Bob through his KeyPackage and Welcome. At epoch 1, Alice prepares an Add for Charlie while Bob prepares a self-update. The [SQLite relay](../server/src/relay.rs) checks sender membership and base epoch, accepts Bob's Commit first, and rejects Alice's stale Add without releasing its Welcome. Bob merges his pending Commit. Alice discards hers, applies Bob's Commit, and retries with a fresh KeyPackage. Charlie joins at epoch 3. Alice then removes him at epoch 4.

The [relay schema](../server/src/relay/schema.sql) stores the full request with its terminal receipt. Accepted rows have a group sequence and serve as immutable envelopes. Stale rows have no sequence. The admission transaction records the event and assigns each delivery a contiguous recipient-local position. After the winning Add for Charlie, the driver discards the response, reopens the relay, and retries Alice’s saved request to recover the receipt.

On each dispatch tick the [dispatcher](../server/src/scenario/dispatch.rs) gives Alice, Bob, and Charlie one turn each in that order. It reads the earliest [unacknowledged recipient inbox row](../server/src/relay/recipient_inbox.rs) for each online device, including devices removed from the current roster. A scripted delay can let the second row arrive first. A blocked or dropped delivery stays eligible for the next tick. The relay holds no transaction while an actor processes a message.

The demo drops Bob's acknowledgment after his self-update. His duplicate response reports his durable cursor, and the relay records the prefix advance and its trace event in one transaction. Later, Charlie's application attempt arrives before his Welcome and blocks while Bob decrypts his copy. Charlie joins on the next tick and decrypts on the following tick.

Actors apply each delivery and advance their cursor in one SQLite transaction. After each Commit, the driver checks that active actors agree on the epoch and epoch authenticator and that recipients can decrypt current messages. Charlie cannot decrypt an epoch 1 message after joining. The driver delays his removal Commit so it can also verify that his epoch 3 state cannot decrypt fresh epoch 4 data.

### Debugger reads

The [in-process debugger](../server/src/scenario/debugger.rs) exposes two serializable views. Each run has a process-local ID and its own temporary databases.

- `ScenarioRun::snapshot()` holds exclusive access to the run between commands. A single relay read transaction captures the roster, epoch, latest accepted sequence, inbox and ACK positions, and `traceCursor`. Each actor reads its applied epoch, pending Commit ID and cursor together. The snapshot also reports each link's manual pause and effective fault for the current phase. Outstanding deliveries include applied positions with lost ACKs.
- `ScenarioRun::events(after, limit)` reads the [durable trace](../server/src/relay/trace.rs) in ascending event-ID order. Start at zero. Pass `nextAfter` as the exclusive cursor for the next page while `hasMore` is true. An empty page preserves the supplied cursor. Zero-sized requests fail and larger requests are capped at 100 events. A snapshot cursor marks the end of the history visible at that boundary. Fetch from zero to display that history on first attachment.

`authenticatorAgreement` is null until local membership and epochs match the relay projection. Once they match, the harness compares authenticators internally and exposes only the boolean result. ACK loss alone does not prevent comparison. Neither view includes plaintext, credentials, MLS bytes, authenticators or error details.

The event log captures relay epochs at write time. Preparation records keep their original metadata and never acquire a sequence from a later receipt. Admission and ACK events share their respective relay transactions. The harness separately records preparation after actor commit, link changes, fault decisions, relay reopen, receipt recovery, waiting, completion and failure. If the event store itself fails, the run still enters the failed state and the failure event is best effort. [Debugger regression tests](../server/src/scenario/tests/read_model.rs)

## Target architecture

The following sections describe the first release. The durable relay lets actors catch up independently after delays or a relay restart. The [browser debugger](../visualization/src/main.ts) shows a protocol timeline, each actor's local epoch, and delivery attempts.

The first release runs one group per scenario with one device per actor. It covers group creation, Add, Remove, self-update, and encrypted application messages. Membership proposals are included inline in their Commits. The topology labels Relay A, B, and C represent logical actor links to one ordering service. Matrix homeservers, Matrix room state resolution, MIMI interoperability, and coordination across relay replicas are outside this release.

## Components and trust boundary

```mermaid
flowchart LR
    Browser["TypeScript debugger"] <-->|"commands and trace"| API["Axum API and scenario driver"]
    API --> Actors["Alice, Bob, Charlie · OpenMLS"]
    API --> Faults["Deterministic link scheduler"]
    Actors -->|"opaque MLS messages and routing metadata"| Relay["Delivery Service"]
    Relay -->|"scheduled deliveries"| Faults
    Faults <-->|"attempts and acknowledgments"| Actors
    Faults -->|"received acknowledgments"| Relay
    Relay --> SQL[("Relay SQLite")]
    Actors --> Local[("Actor-local MLS storage")]
```

| Component | Responsibility |
| --- | --- |
| Scenario driver | Owns scripted inputs and logical time. Registers fixture identities, invokes actors, and schedules controlled faults. |
| MLS actors | Own signing keys, KeyPackage private material, group state, staged Commits, and plaintext. Validate fixture credential bindings and use OpenMLS for message processing. Serialize state mutations per actor and group. |
| Delivery Service | Accepts envelopes, arbitrates Commits, maintains routing membership, and durably queues deliveries. Accepts bytes and explicit routing metadata from the fixture actors. |
| Link scheduler | Delays, drops, duplicates, or reorders delivery attempts and acknowledgments for selected logical links. Uses a scripted order or a seed and stable tie-breakers. |
| Browser | Drives scenarios and renders sanitized snapshots and trace events. Reads actor outcomes such as decryption success and relay outcomes such as admission and retry. |

Use one local Rust process with Tokio and Axum. Actor and relay code have separate interfaces and storage. This is a trusted fixture harness with a logical boundary inside a shared process. Bind the control API to loopback. Keep group secrets, private credentials, plaintext, raw MLS payloads, and epoch authenticators out of browser responses and logs. Routing metadata such as actor IDs, group IDs, epochs, message kinds, and sizes is visible to the relay. The fixture trace can report whether active actors agree on their MLS epoch authenticator, using a boolean comparison inside the harness.

### Actor state

Each actor owns a stable device identity, an independent OpenMLS provider, and its current membership. Only a joined actor has a group session. While a Commit is pending, the session still exposes the applied epoch and member list. [ADR 0002](decisions/0002-actor-state.md) describes the transitions and how the actor recognizes its own accepted Commit.

## Ordering and delivery

Three values describe different parts of the system.

| Value | Meaning |
| --- | --- |
| MLS epoch | Each actor's cryptographic group version, advanced locally by applying the winning Commit or joining through its Welcome. |
| Relay epoch and group sequence | The relay's projected epoch and the sequence of accepted envelopes within a group. The projection advances when the relay admits a Commit. |
| Inbox position | A contiguous queue position assigned per recipient and group, covering only messages intended for that recipient. |

The relay accepts the first eligible Commit for a group and base epoch whose transaction commits successfully. In that transaction, check the sender's routing membership and expected epoch, append the envelope, advance the routing projection, persist the submission outcome, and queue every recipient delivery. A uniqueness constraint on the accepted Commit's group and base epoch backs up the transaction. A successful response means durable admission. Each recipient's OpenMLS instance still decides whether it can authenticate and apply the message. An unexpected rejected winning Commit stops the scenario with an explicit error. The lab assumes valid fixture-generated input and has no reconciliation protocol for a poisoned epoch. [RFC 9750 §§5.2–5.3](https://www.rfc-editor.org/rfc/rfc9750.html#section-5.2)

- **Add** · The existing roster, including the sender, receives the Commit. The joining actor receives only the matching Welcome. That Welcome is queued in the same transaction as the winning Commit and precedes any later delivery to the new member. The signing actor builds it using the joiner's public KeyPackage. The joiner verifies the expected identity and resulting group through OpenMLS and fixture policy. The harness hands each KeyPackage to at most one join attempt, including a losing attempt, and generates a fresh one for a retry.
- **Remove** · The pre-Commit roster, including the removed actor and the sender, receives the Commit. The removed actor processes the removal through OpenMLS and retires its group state. The updated roster receives subsequent applications. Already-queued deliveries retain their original recipients. A test fixture can present post-removal ciphertext to the removed actor directly to verify denial independently of routing.
- **Application data** · The sender encrypts against its applied epoch. The relay accepts current-epoch envelopes from the projected roster and queues them for the other current members. A stale sender catches up before preparing fresh ciphertext. The lab's route order puts older accepted application deliveries before later Commits for a recipient. Application admission alone leaves both epochs unchanged.

The committer stages a candidate locally and merges it only on processing its own accepted Commit from the ordered inbox. If another Commit wins, the losing actor discards its pending candidate before applying the winner. It may retry the intent at the new epoch with a new submission ID and newly produced bytes once the intent is checked against the new membership. A timed-out submission has an unknown outcome. Retry the original submission unchanged before abandoning candidate state. [RFC 9420 §14](https://www.rfc-editor.org/rfc/rfc9420.html#section-14) · [OpenMLS Book](https://book.openmls.tech/)

To tolerate reordered arrivals, actors apply only the next inbox position. An ahead-of-cursor attempt is reported as blocked and retried after earlier positions become available. An actor persists its OpenMLS mutation and applied inbox position in one local transaction before acknowledging. Repeated deliveries at already-applied positions are acknowledged again without running OpenMLS a second time. An acknowledgment reports the actor's highest contiguous applied position. The relay advances its acknowledged prefix only for a valid position in that recipient's inbox, and ignores older acknowledgments. Actor progress and relay acknowledgments can temporarily differ when an acknowledgment is lost. No recipient's offline state blocks the relay from accepting work or other recipients from catching up.

## Persistence and recovery

The actor store commits OpenMLS changes and inbox progress on one SQLite connection. The storage decision also describes a future SQLx integration. [ADR 0003](decisions/0003-actor-storage.md)

Each actor commits its sender ratchet update and outgoing application ciphertext together in its own SQLite database. Before delivery attempts, the dispatcher retries pending sends from online actors using their saved submission IDs, epochs and ciphertexts. Accepted and stale receipts retire the corresponding outbox rows. A stale send requires a fresh decision about the new membership.

The relay's `recipient_inbox` table is an ordered inbox for each device. Rows beyond each device's acknowledged position form the relay's transactional outbox. Admission commits the envelope, routing projection, receipt, recipient rows and event together. After a restart the dispatcher reads pending rows from SQLite. The [durable queue guide](durable-queue.md) follows the demo through admission, lost acknowledgments, reordered delivery and crash recovery.

A submission ID is scoped to the group and sender. Look up a prior outcome before evaluating the current epoch. Identical retries return that outcome and allocate no new deliveries. An existing ID presented with a different epoch, target, or payload returns an idempotency conflict. Persist both accepted and terminal stale outcomes. Retry transient storage failures with the same submission ID.

Relay restart and full process restart are distinct test cases. The MVP's restart fault closes and reopens the relay store and dispatcher while the harness retains actor and scheduler state. Recipient mutation and applied-position storage still share an actor-owned transaction so an acknowledgment can be retried safely. Persisting scenario control state and restarting the entire process are follow-ups. See [ADR 0001](decisions/0001-single-ordering-authority.md) for the concurrency and crash boundaries.

## Debugger interface

From `server/`, `cargo run` still plays the CLI demo and exits. Run `cargo run -- --serve` to start the [HTTP API](../server/src/api.rs) on `127.0.0.1:3000`. Supply a different port with `--serve 8080`, or use `--serve 0` to select an available port. In an interactive terminal, press Enter to finish in-flight requests and remove temporary runs. Abrupt process termination can leave temporary directories behind.

The [run registry](../server/src/api/runs.rs) serializes reads and commands separately for each run. Tokio's blocking pool runs SQLite and OpenMLS operations. A command and its resulting snapshot hold the same run lock. Concurrent requests for other runs can proceed independently. Completed and failed runs remain readable until the server stops.

| Endpoint | Contract |
| --- | --- |
| `POST /runs` | Send `{"scenario":"demo"}`. Returns HTTP 201 and a numeric `runId`. |
| `POST /runs/{runId}/commands` | Send `{"type":"step"}`, `{"type":"pauseLink","device":"charlie"}` or `{"type":"resumeLink","device":"charlie"}`. Returns the resulting snapshot. |
| `GET /runs/{runId}` | Return actor and relay state, link states, and a trace cursor from a consistent snapshot. |
| `GET /runs/{runId}/events?after={eventId}&limit=100` | Read an ascending page of durable events. Defaults to `after=0` and `limit=100`. |
| `GET /runs/{runId}/live` | Upgrade to a notification-only WebSocket for this run. The first message reports the latest committed event ID. |

POST requests require `Content-Type: application/json` and accept up to 4096 bytes. Device names are `alice`, `bob` and `charlie`. Repeating a link setting has no effect. Every accepted step advances a tick, so read the snapshot after a lost response before deciding to step again.

Errors use a fixed JSON shape such as `{"error":{"code":"run_not_found"}}`. Unknown runs return 404, commands on terminal runs return 409, and internal failures return 500 without provider diagnostics. Invalid IDs, devices, scenarios and paging parameters return 400. JSON errors use 400 for malformed syntax, 413 for oversized bodies, 415 for missing or unsupported media types and 422 for an invalid request shape.

Trace events include a per-run event ID, logical tick, event kind, and relevant group sequence, submission ID, actor, inbox position, and epoch values. The event ID orders observations, while the inbox position orders MLS processing for one recipient. The timeline distinguishes prepared, admitted, stale, attempted, blocked, applied, duplicate, and acknowledged events.

### Live updates and reconnects

The [WebSocket handler](../server/src/api/live.rs) subscribes before accepting the upgrade. It sends a JSON text frame such as `{"type":"eventsAvailable","latestEventId":42}` immediately on connection, including zero for an empty run. Further frames report advances of the durable cursor. The run publishes under its command lock. Socket writes happen outside that lock and slow clients can receive a single update covering multiple commands. A write that stalls for ten seconds ends the connection. Commands still go through HTTP.

1. Connect the socket before fetching the snapshot and event history. Keep the highest advertised ID, including any notifications received during HTTP requests.
2. Read pages starting at the last rendered event ID for this run, or zero on first attachment. Advance the cursor only as rows are rendered. Continue while `hasMore` is true or a higher advertised ID is outstanding.
3. Refresh the snapshot after catching up. If its `traceCursor` is ahead, fetch again. Ignore duplicate or older hints.
4. On disconnect, repeat with the saved cursor. The [browser session](../visualization/src/synchronization.ts) retries the WebSocket with increasing delays and checks HTTP state during reconnection. A page reload rebuilds the timeline from zero. The [reconnect tests](../server/src/api/tests/live.rs) cover missed events across relay restart and attachment after completion.

## Matrix connection

A Matrix integration would have to bind account and device identities to MLS credentials, map room authorization to membership operations, and define where Commit arbitration lives across homeservers. Matrix room events form a DAG with a partial order. The lab's group sequence is a local Delivery Service policy. The logical links illustrate independent availability and retries without implementing a federation protocol. [Matrix Server-Server API](https://spec.matrix.org/latest/server-server-api/#pdus)

See the [implementation plan](implementation-plan.md) for milestones and acceptance scenarios.
