# ADR 0002 · Separate device identity, membership, and pending submissions

**Status** · Accepted

## Context

Bob needs signing keys and private KeyPackage material before he joins. Alice needs to keep reading her current group while her Add awaits delivery. Storing the group and pending Commit in independent optional fields also allowed an impossible combination, an unjoined actor with a pending Commit.

## Decision

The [actor](../../server/src/actor.rs) owns an `Identity` containing the signer and public credential binding. It also owns an independent OpenMLS provider for cryptography, randomness, and local storage. Both live for the lifetime of the device, across membership transitions.

Use runtime enums so the scenario driver can hold actors of the same Rust type at different stages. `Membership` is either `Unjoined` or `Member` with a `GroupSession`. The session owns the OpenMLS group and a `SubmissionState` of `Ready` or `Pending`.

| Starting state | Successful operation | Result |
| --- | --- | --- |
| Unjoined | Create a group | Ready at epoch 0 |
| Unjoined | Verify and process a Welcome | Ready at the Welcome's epoch |
| Ready | Prepare an Add | Pending at the same epoch with the same members |
| Pending | Merge the matching accepted Commit | Ready at the next epoch with the joiner added |

OpenMLS holds the staged cryptographic change. The session keeps a copy of the serialized Commit so it can compare the driver's echo byte for byte. The driver decides which Commit was accepted. Matching bytes establish which local change to merge.

## Consequences

The actor must keep its submission state synchronized with OpenMLS. A second Add or a mismatched echo leaves the original candidate pending. A successful merge clears it. Callers can distinguish these cases through `ActorError` variants such as `CommitAlreadyPending`, `CommitMismatch`, and `NoPendingCommit`. Provider and wire-format failures retain their underlying errors for diagnosis.

The current in-memory flow retains only the Commit bytes in the session. When relay retries are implemented, the actor will also need the original submission ID, routing metadata, and matching Welcome to retry an Add after an unknown outcome. See [ADR 0001](0001-single-ordering-authority.md) for admission and recovery rules.
