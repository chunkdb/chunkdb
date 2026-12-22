# Event journal

chunkdb keeps the current state and a bounded change feed; a durable slot lets your application copy every committed change into a journal in its own store.
The [Go journal example](https://github.com/chunkdb/chunkdb-go/blob/main/v2/examples/journal/main.go) is a runnable implementation of the collection and resume steps.

## Collect changes

Create the slot before the writes you need to keep. The example uses a fresh data directory and the first administrator `admin`.

```cql docs-check session=main
CREATE TABLE journal_demo (kind u8) CHUNK 2 x 2
SET BLOCK 0 0 IN journal_demo kind = 1
CREATE SLOT 'journal' ON journal_demo
SET BLOCK 1 0 IN journal_demo kind = 2
```

```output
OK
1
OK
2
```

The slot holds only the change committed after CREATE SLOT:

```sh docs-check-replay
chunk-cli --uri "$CHUNKDB_URI" watch journal_demo --slot journal
```

```output
start <epoch>:1
schema <epoch>:2 version 1
change revision 2 time_ms <time-ms> user admin
  block 1 0: (absent) -> {kind = 2}
```

Use an unfiltered slot in the default change format to retain individual commits. The CLI acknowledges after printing. A collector should use a client API and ACK only after its own store has synced the entry.

Store the epoch, revision, schema version, `commit_time_ms` (printed as `time_ms`), user, block changes, chunk metadata changes, tag and any messages together. Order entries by revision within an epoch. The server clock can move backward.

Save each schema event with its version and both sets of columns. Schema events require no ACK. Save progress before acknowledging it, after applying all preceding changes.

## Take a base snapshot

Changes before CREATE SLOT are only in the table state, so a journal starts with a base snapshot taken after CREATE SLOT.
On one connection to the writer, start `BEGIN READ ONLY` and run DESCRIBE to capture the table's `epoch`, schema `version` and snapshot `revision`. Read the table in that transaction with GET AREA, or with SCAN CHUNKS followed by GET CHUNK for a larger table. The following example shows the data read and transaction boundaries.

```cql docs-check session=main
BEGIN READ ONLY
--blocks GET AREA 0 0 TO 0 0 FROM journal_demo
COMMIT
```

```output
OK
chunk 0 0
  version = 2
  schema_version = 1
  commit_time_ms = <time-ms>
  present = 2 of 4 blocks
  block 0 0
    kind = 1
  block 1 0
    kind = 2
(nothing written)
```

Publish the baseline only after COMMIT succeeds. Discard the reads and start a new transaction on a snapshot conflict, including `CONFLICT reason=table_changed` if the table was swapped during the read. Snapshot reads are subject to the transaction's [duration and history limits](TRANSACTIONS.md#limits).
Keep the epoch, schema version and snapshot revision with the stored baseline. Use the snapshot revision as its journal position. A returned chunk version can include a name floor.
Before publishing, confirm that the slot still belongs to the snapshot epoch. If the source uses relaxed durability, also require a successful [FLUSH WAL](durability/flush-wal.md) on the same writer before that check.

## Rebuild a point in time and render a timelapse

1. Load a snapshot of the same epoch whose position is at or before your target revision.
2. Replay the journal entries of that epoch after the snapshot's revision in order up to the target revision. Treat chunks absent from the snapshot as empty at that revision.

Each entry holds the values of its blocks after the change, where an absent value deletes the block, and each changed chunk metadata row after the change.

[CHUNKS](reference/feed/chunks-pushes.md) replaces each listed chunk with its form or removes it on null. A lagging unpartitioned watch can merge several commits, losing the intermediate states a timelapse needs.

Choose a target revision for an exact replay boundary. A timestamp alone cannot identify one. Schema changes can affect existing rows without a corresponding row change in the feed.

A replay stops at the first entry with a schema version above its snapshot's, so take a new base snapshot after each schema change; targets between the change and that snapshot's position cannot be rebuilt.
Keep the journal as segments, files that each start after a base snapshot or after the previous segment.
A timelapse is one replay: load a snapshot, replay the following segments in order, and render a frame each time the replay passes the next revision or time step; at a schema change it continues from the next snapshot.

## Retention

The slot retains unacknowledged changes up to the table's `slot_max_bytes`, 1073741824 bytes by default.
When the collector falls further behind, the slot becomes lost: WATCH answers SLOT_LOST and the journal has a gap.
Then drop and recreate the slot, take a new base snapshot, and start a new segment; the changes between the last stored entry and that snapshot are not in the history.
chunkdb discards acknowledged changes, so the application owns the history: take snapshots periodically; a snapshot needs every later segment, so delete old segments together with the snapshots before them.

## Resume after a crash

ACK persistence is asynchronous, so after a crash the slot can deliver changes the store already holds.
Make store writes idempotent by `epoch:revision`, and skip a change at or below the last stored revision of that epoch, and a schema event whose version is already stored, because a resumed watch describes the schema again.

Resume with `WATCH journal_demo SLOT 'journal' AFTER epoch revision` using the last durably stored position. If the slot's saved ACK is ahead of the journal, rebuild the baseline.

Remove an incomplete last entry; it was never acknowledged, so the slot delivers it again.

- `resync`: the history after your position is unavailable, for example after the table was recreated; start a new segment from a base snapshot.
- `SLOT_LOST`: the collector fell behind, a projected column was dropped (`schema_filter`), or the slot was dropped while it was watched; follow [Retention](#retention).
- `SLOT_BUSY`: another collector, or the connection of the crashed one, holds the slot; stop it or watch with TAKEOVER.
- `NO_TABLE` can mean a dropped table or loss of READ access.

See [Change feed](CHANGE_FEED.md), [Resume a consumer](FEED_RESUME.md), and [Feed statements](reference/FEED.md).
