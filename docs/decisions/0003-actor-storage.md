# ADR 0003 · Commit MLS state and inbox progress in one actor-local transaction

**Status** · Accepted

## Context

An actor can apply a Commit and lose its acknowledgment. On redelivery it must know whether it has already advanced its MLS state. The epoch alone cannot answer that question. Decrypting an application message advances the receive ratchet and inbox cursor within the same epoch. [Ordering and delivery](../architecture.md#ordering-and-delivery)

## Decision

Give each device its own SQLite database. Use `rusqlite` and `openmls_sqlite_storage` with OpenMLS 0.9.2. The synchronous driver can open a transaction and lend its connection to the OpenMLS provider. OpenMLS owns the group state and key material. The application stores the device’s public identity binding, pending submission, and applied inbox position for each group in the same database. [Actor store](../../server/src/actor/storage.rs)

For each delivery, acquire the SQLite write transaction and read the cursor. Return the highest applied position for a duplicate, or the next expected position for a gap. For the next contiguous position, load a working actor, apply the MLS operation, update any pending submission, and advance the cursor. Commit before returning plaintext or acknowledging delivery. If a write fails, discard the working actor so the next attempt reloads the committed state.

Preparing a Commit persists both the OpenMLS staged change and the original submission, including the matching Welcome for an Add. Preparation leaves the inbox cursor unchanged. Processing the winning delivery merges the actor’s own candidate or discards it and applies the peer’s Commit. Removal retires the group while preserving the cursor so the actor can acknowledge a repeated removal. [Pending Commit tests](../../server/src/actor/storage/tests/pending.rs) · [Inbox tests](../../server/src/actor/storage/tests/inbox.rs)

## Consequences

The actor can recover independently when its database reopens. Its durable cursor may lead the relay’s acknowledged position until a retry succeeds. The scripted demo creates fresh databases for each run and reopens them at recovery checkpoints. Full-process recovery would also require persistent scenario and relay state. [Scenario recovery test](../../server/src/scenario.rs)

## Future async integration

When the driver adopts Tokio, we can transition to `openmls_sqlx_storage` and `sqlx` for async SQLite access. The actor would begin a SQLx transaction, lend its connection to the provider via `&mut *transaction`, then write the cursor and await commit on that same transaction. In provider version 0.3.0 the OpenMLS storage methods remain synchronous. They drive SQLx internally with `block_in_place` and require a multithreaded Tokio runtime. [Provider transaction and runtime documentation](https://docs.rs/openmls_sqlx_storage/latest/openmls_sqlx_storage/)

Before switching, check schema and codec compatibility for any actor files that need to survive the transition, and run the existing rollback, redelivery, and reopen tests against the SQLx implementation.
