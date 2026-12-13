# Durable delivery with SQLite

The relay's `recipient_inbox` table has two jobs. For each device it is an **ordered inbox** of every delivery addressed to that device in a group. For the relay, the rows beyond each device's acknowledged position form a **transactional outbox**. The relay commits those rows together with the admission decision, so an accepted message survives a restart even if the first delivery attempt never starts.

An admission receipt tells the sender that the relay saved the message. An acknowledgment (ACK) tells the relay how far a recipient has processed its inbox. The sender can receive a receipt while every recipient is offline.

## From sender to recipient

Each recipient processes its own copy of the winning Commit. The sender receives an echo through its own inbox.

```mermaid
flowchart TD
    S["Sender SQLite · staged Commit and pending_submission"]
    subgraph Relay["Relay SQLite"]
        A["Admission transaction"]
        M["submissions · envelope and receipt"]
        Q["recipient_inbox · one row per recipient"]
        G["groups · epoch and roster"]
        E["events · admission history"]
        K["acknowledgments · confirmed prefix"]
        A --> M
        A --> Q
        A --> G
        A --> E
    end
    S -->|"Submit saved request"| A
    A -->|"Receipt after commit"| S
    Q -->|"Routing and position"| D["Dispatcher"]
    K -->|"Skip confirmed positions"| D
    M -->|"Payload by group sequence"| D
    D -->|"Delivery attempt"| R["Recipient SQLite · OpenMLS state and inbox_progress"]
    R -->|"ACK after local commit"| K
```

| Store | Durable record | What it answers |
| --- | --- | --- |
| Sender | `pending_submission` | Which staged Commit, ID, routing metadata and optional Welcome can I resubmit after a lost response? |
| Relay | `submissions` | Which request used this ID, what was its outcome, and where are the accepted bytes? |
| Relay | `recipient_inbox` | Which envelope and message kind belong at this recipient's position? |
| Recipient | `inbox_progress` | Through which position have I committed the corresponding OpenMLS changes? |
| Relay | `acknowledgments` | Through which position has the recipient confirmed processing? |

The sender saves its staged OpenMLS change and original Commit request in one local transaction. It merges the change when it processes its own winning echo. If a peer wins, it discards the candidate and applies the peer's Commit together. [Actor storage](../server/src/actor/storage.rs)

For application messages, the sender commits its ratchet update and an `application_outbox` row together. Each send gets a unique submission ID. While that ID is pending, preparing it again returns the original epoch and ciphertext. The driver normally submits immediately. At the start of each dispatch tick, online actors retry outstanding rows in preparation order. The demo reopens Alice's database before her first submission to exercise this path. [Scenario driver](../server/src/scenario.rs) · [Dispatcher](../server/src/scenario/dispatch.rs)

An accepted or stale receipt retires the row. A stale message needs a new send decision at the current epoch. The outbox stores only the encrypted message and routing metadata. The driver must use a fresh ID for each new send, including after cleanup.

## Admission and routing

The relay acquires a SQLite write transaction and checks `(group_id, sender, submission_id)` before evaluating the current epoch. An identical retry returns the saved accepted or stale outcome, even after the epoch advances. Changing the operation, epoch, target, payload or Welcome under that ID yields an idempotency conflict.

For a new eligible request, the relay assigns a group sequence, writes the envelope and receipt, queues all recipients and records the admission event in one transaction. A Commit also updates the projected epoch and roster. A unique index allows one accepted Commit per group and base epoch. A stale submission gets a terminal receipt and event without a sequence or deliveries. [Admission code](../server/src/relay.rs) · [Schema](../server/src/relay/schema.sql)

**Retrying a submission** means sending the original ID and bytes after an unknown outcome. If SQLite returns `BUSY`, the relay retries admission up to three times under the same ID. **Retrying a stale intent** means first applying the winner, checking the new membership and preparing a fresh request with a new ID. An Add needs a fresh KeyPackage.

### How the three counters differ

The demo below shows the relay epoch after each admission. A recipient's local MLS epoch can lag until it applies the Commit or joins through a Welcome. Every accepted envelope gets a group sequence. Each device gets contiguous positions only for its own deliveries.

| Group sequence | Accepted envelope | Relay epoch | Alice position | Bob position | Charlie position |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | Alice adds Bob | 1 | 1 | 1 | — |
| 2 | Alice sends an application | 1 | — | 2 | — |
| 3 | Bob updates his keys | 2 | 2 | 3 | — |
| 4 | Bob sends an application | 2 | 3 | — | — |
| 5 | Alice adds Charlie | 3 | 4 | 4 | 1 |
| 6 | Alice sends an application | 3 | — | 5 | 2 |
| 7 | Alice removes Charlie | 4 | 5 | 6 | 3 |
| 8 | Alice sends an application | 4 | — | 7 | — |

At sequence 5, Alice and Bob receive the Commit at position 4. Charlie receives the matching Welcome at position 1. All three rows reference the same `submissions` record by `(group_id, sequence)`. The row's `kind` selects the Commit or Welcome bytes. Alice's earlier stale Add released no Welcome.

Commits go to the pre-change roster, including the author and any removed device. Applications go to the other current members. Charlie can therefore collect his removal at position 3 after coming back online, even though he has no row for sequence 8.

## Dispatch and delivery retries

Each dispatch tick gives online devices one turn each in Alice, Bob, Charlie order. The dispatcher selects the earliest pending row for that group and recipient. The acknowledged prefix starts at zero. A scripted delay sets the offset to one so the following row can overtake the first. [Pending query](../server/src/relay/recipient_inbox.rs) · [Dispatcher](../server/src/scenario/dispatch.rs)

```sql
SELECT sequence
FROM recipient_inbox
WHERE group_id = ?1 AND recipient = ?2
  AND position > COALESCE((
      SELECT position FROM acknowledgments
      WHERE group_id = ?1 AND recipient = ?2
  ), 0)
ORDER BY position
LIMIT 1 OFFSET ?3;
```

Reading a row leaves it in place. A dropped attempt stays eligible for the next tick, and a paused link can resume independently. Acknowledged rows remain available for the run's history. SQLite holds all pending work. An optional in-memory scheduler could cache ready positions and rebuild them from this query after a restart.

The relay releases its database transaction before the actor runs. The actor compares the incoming position with its durable cursor inside an actor-local transaction.

| Incoming position | Actor outcome | Relay action |
| --- | --- | --- |
| At or below the cursor | `Duplicate` skips OpenMLS and returns the current cursor. | Accept the cumulative ACK again. |
| Exactly one beyond the cursor | `Applied` commits the MLS change and cursor together, then returns the result. | Advance the acknowledged prefix when the ACK arrives. |
| Beyond the next position | `Blocked` reports the missing position and leaves the cursor in place. | Keep the row pending and retry after the prerequisite. |

### Lost acknowledgment

Bob applies his self-update once. The lost ACK leaves the relay one position behind until the next attempt.

```mermaid
sequenceDiagram
    participant R as Relay
    participant B as Bob
    participant DB as Bob SQLite
    R->>B: Commit at position 3
    B->>DB: Merge pending Commit and save cursor 3
    DB-->>B: Committed at epoch 2
    B--xR: ACK 3 lost
    Note over R: Acknowledged through 2
    R->>B: Retry position 3
    B->>DB: Read cursor
    DB-->>B: Already applied through 3
    B-->>R: Duplicate, ACK 3
    R->>R: Commit prefix 3 and acknowledgment event
```

An ACK covers **every contiguous position through the reported cursor**. If Bob has applied positions 2 and 3 and both ACKs disappear, a retry of position 2 returns ACK 3. The relay validates the position against that group's recipient inbox and records a prefix advance and its event atomically. Repeated and older ACKs have no effect.

### Application before Welcome

Charlie can receive an attempt for position 2 while his cursor is still zero. Bob can process his own copy immediately.

```mermaid
sequenceDiagram
    participant R as Relay
    participant B as Bob
    participant C as Charlie
    R->>B: Tick 9, application at position 5
    B-->>R: ACK 5
    R->>C: Tick 9, application at position 2
    C-->>R: Blocked, expected position 1
    R->>C: Tick 10, Welcome at position 1
    C-->>R: Joined at epoch 3, ACK 1
    R->>C: Tick 11, retry application at position 2
    C-->>R: Decrypted once, ACK 2
```

## Crash recovery guarantees

For each group and device in the trusted fixture, **relay acknowledged position ≤ actor applied position ≤ highest queued position**. Equality means the device has caught up and the relay has received its ACK. Delivery attempts can repeat. The actor commits at most one MLS state transition per position, including receive-ratchet changes for application data.

| Interruption | What survives and how work resumes |
| --- | --- |
| Before application preparation commits | The sender ratchet update and outbox insert roll back together. |
| After preparation, before submission | The sender recovers the original ID, epoch and ciphertext from its outbox. |
| After admission, before sender cleanup | The sender resubmits the saved request and recovers the same receipt without queuing another delivery. |
| Before admission commits | SQLite rolls back the proposed projection, receipt, envelope, deliveries and event. Retrying can claim the next sequence and positions without gaps. |
| After admission commits, before response or dispatch | The original receipt and all deliveries survive. An identical resubmission returns the saved outcome. The dispatcher can discover the rows independently. |
| During actor processing, before local commit | The MLS mutation and cursor roll back together. The same delivery remains eligible. |
| After actor commit, before the relay receives the ACK | The actor recognizes the retry as a duplicate and reports its cursor without decrypting again or merging the Commit twice. |
| During the relay's ACK transaction | A failure rolls back both the prefix advance and its event. The relay can retry the delivery. |
| After the ACK commits | The next pending query skips the entire acknowledged prefix, including after reopening the relay. |

These guarantees cover database recovery within a lab run. The harness keeps the scripted clock and control state during a relay restart. A fresh process starts a new run, and normal exit removes its temporary databases. An unexpected OpenMLS rejection of a winning Commit stops the scenario for inspection.

Run `cargo run` from `server/` to follow the demo and `cargo test` to exercise the recovery boundaries. [Relay tests](../server/src/relay/tests.rs) · [Actor inbox tests](../server/src/actor/storage/tests/inbox.rs) · [Dispatch tests](../server/src/scenario/tests.rs)
