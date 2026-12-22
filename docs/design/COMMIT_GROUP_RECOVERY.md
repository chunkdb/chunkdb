# Commit group recovery ownership

The server does not use this design: the owner is always INACTIVE, and startup settles grouped frames only through the [synced transaction slot](../storage-format/transaction-intents.md#cross-table-decisions) before it opens a table.

The [coordinator](COMMIT_GROUP_COORDINATOR.md) implements the evidence checks below for a journal owner in state ACTIVE. Tests build such an owner in private directories. Creation and `ENABLE FEATURE` only install the INACTIVE root through the [bootstrap](COMMIT_OWNER_BOOTSTRAP.md).

A revision above a member's revision is never evidence that the member survived. Every check needs explicit coverage.

## Objects

`chunkdb.groups.owner` is the publication root. Immutable objects live in `chunkdb.groups.objects` under their SHA-256, and each reference also binds the length and kind.

- An INACTIVE root selects nothing and certifies that no grouped frame was ever authorized. An ACTIVE root names complete contexts and never returns to INACTIVE. A PENDING root adds the exact previous root and a replacement plan.
- The coverage tree has one leaf per chunk coordinate and table epoch. A leaf is an image, a retained deletion, a forgotten deletion or a never-written state, with the digest of the artifact it names.
- A leaf lists the group members its artifact contains, and the member that produced its current state, if any. An observed member is never a producer.
- The retained-group tree holds each group's decision, members, required observations, durability evidence and owner edges.
- Pages are at most 64 KiB. Member, observation and edge sets are at most 256 MiB each and are streamed.

[Owner formats](COMMIT_GROUP_OWNER_FORMAT.md) and [owner values](COMMIT_OWNER_VALUES.md) give the bytes.

## Discovery

Discovery needs an exclusive, quiescent writer and the canonical ACTIVE root.

1. It scans the selected journal generation and yields each decision and receipt with its offset, extent and digest.
2. It enumerates every managed table through pinned directory handles, including WALs of chunks that the coordinate index does not list.
3. It streams each WAL through the ordinary parser and yields every complete GROUP frame with its table epoch, coordinate, revision, offset and digest.
4. It hashes each file before and after the scan and rechecks names, extents and native identities. Any change refuses the whole observation.

Member counts in frames are claims. Memory is bounded by measured records, and joins use private scratch files.
A group without a decision is discovered from its surviving frames. The first frame of the group on each coordinate is then a rollback boundary.

A torn WAL tail is accepted only when no later complete frame can be hidden behind it. The [live-WAL tail rules](../storage-format/wal-recovery.md) state each case.

## Proofs

- **Rollback anchor.** A changed member names its earlier durable image, retained deletion or never-written state. The reader checks the exact image bytes or the committed coordinate-index selection. A certified WAL prefix is checked by length and digest.
- **Coverage.** The named image or deletion must match the leaf's digest, revision, time and schema. Every covered member must match its original decision and have an owner edge back to the leaf.
- **Observation.** A member that a group only read needs a capsule. It binds an exact image, deletion or WAL prefix that yields the observed revision.
- **Dependencies.** A WAL prefix can contain frames of earlier groups. Those groups must be complete, or covered by a checkpoint, and must precede the dependent group in the journal.
- **Retained IDs.** Each inventory entry must name a selected group and its exact owner edge. The newest certified decision for the same key within the inventory cut must be that group.
- **Feed history.** An edge names a live slot, one archive that contains the revision and the exact frame.
- **Transitions.** A replacement plan or restore provenance must match the participants in both directions. A retired table epoch is checked against its original manifest.

## Plan

`AdmitRecoveryPlan` classifies each group as complete, superseded by checkpoints, or incomplete.

- An incomplete group is rolled back whole. The plan adds every later group on the affected WALs and every group that observed the removed bytes.
- A cut never goes below a certified prefix, never passes interior damage, and needs a durable base older than the first removed frame.
- A synced decision or a receipt with a missing required member is damage, not a crash tail.
- The plan yields outcomes, replay flags and WAL cuts. It changes no file.

## What an active owner still needs

None of these steps exists in the server:

- restart-safe repair from an admitted plan before any table opens;
- publication of an ACTIVE root, and of PENDING transitions for checkpoints, compaction and lifecycle changes;
- settlement of relaxed groups before a checkpoint, barrier or later synced write crosses them;
- retirement of journal records and collection of seals under a durable reference cut;
- backup and restore of an ACTIVE owner with rewritten identities.

A shared-writer directory cannot activate an owner, and a read-only opener can neither activate nor repair one.
