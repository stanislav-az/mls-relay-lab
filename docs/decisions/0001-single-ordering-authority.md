# ADR 0001 · One ordering authority per group

**Status** · Proposed

## Context

Two members can independently create valid Commits from the same MLS epoch. The lab needs a reproducible winner, a way to discard the losing candidate, and durable delivery when the winning response or broadcast is interrupted. The simulated links can be unavailable independently.

## Decision

Use one logical Delivery Service with a SQLite-backed admission transaction. First durable admission wins for each group and base epoch. For the demo, a scripted barrier prepares both candidates before submitting them in a controlled order. A concurrency test submits both together and accepts either result as long as exactly one wins.

Acquire the SQLite write transaction before evaluating a new submission's preconditions, or use an equivalent conditional update with transactional retry. Within the transaction, check stored submission identity first, then the current routing epoch and membership. Write the accepted envelope, resulting projection, submission receipt, recipient rows, and admission event together. Queue the committer's own echo and any Welcome as part of the same write. Publish and dispatch only from committed records. Network waits occur outside the transaction. SQLite can return a busy error when another connection holds the write lock. Retry that transaction under the original submission ID. [SQLite transactions](https://www.sqlite.org/lang_transaction.html)

Each actor serializes local MLS operations. Its storage transaction persists the applied inbox position alongside group mutations. This includes Welcome processing and removal, even when there is no active group left. Keep pending Commit state and its original submission data together until its outcome is known. A relay acknowledgment can be lost independently of either transaction. Unacknowledged rows in `recipient_inbox` form the relay's transactional outbox. The actor cursor handles the resulting duplicate delivery. [Durable queue and recovery](../durable-queue.md)

## Consequences

- Successful admission, delivery attempts, and cryptographic application are separate states the debugger can show.
- Actors can lag behind the relay. They converge after eligible deliveries resume, provided clients accept the admitted Commit.
- Group-wide sequence numbers simplify inspection. Recipient inbox positions handle filtering by membership without treating an intentional group sequence gap as a loss.
- The lab needs the ordering service to accept new submissions. Multi-writer convergence would require a distinct design for arbitration and partition recovery.
- The relay trusts the controlled harness to submit consistent routing metadata and valid MLS messages. Cryptographic validation and fixture credential policy remain the actors' responsibility. A winning but invalid Commit is an observable terminal failure of the run. [RFC 9750 §§5.2–5.3](https://www.rfc-editor.org/rfc/rfc9750.html#section-5.2)

An in-memory queue is enough for the first OpenMLS experiment. Keeping it as the final store would lose the admission and dispatch record on restart. A decentralized ordering scheme would make reconciliation a second project. The single authority keeps the demo centered on the behavior at the MLS and delivery boundary.
