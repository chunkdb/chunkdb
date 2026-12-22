# Consume the change feed

Use WATCH on a dedicated connection to follow a table's committed changes. Use a durable slot if you need to resume after the live history expires or the server restarts. The [quick start](QUICK_START.md) shows how to connect with the CLI.

## Start a watch

Create a table with ADMIN on its name. The example uses the first administrator `admin` and a fresh data directory.

```cql docs-check session=main
CREATE TABLE world (kind u8) CHUNK 2 x 2
```

```output
OK
```

In a second terminal, connect with READ on the table. With no saved position, the watch starts at the completed revision.

```sh docs-check-watch
chunk-cli --uri "$CHUNKDB_URI" watch world
```

```output
start <epoch>:0
change revision 1 time_ms <time-ms> user admin
  block 0 0: (absent) -> {kind = 1}
```

After the start line, write from the first session:

```cql docs-check session=main
SET BLOCK 0 0 IN world kind = 1
```

```output
1
```

A change carries before and after rows, the writing user and the commit time. An absent or deleted row is null. Chunk-column changes carry their own before and after rows, including writes with no block changes. One transaction has one revision, and schema pushes precede changes that need that schema. Order by revision within an epoch because timestamps can move backward. A [write tag](protocol/write-tags.md#write-tags) travels with its commit in live delivery and in slot replay across restart while its history is retained.
On a `relaxed` table, ordinary WATCH can report a committed change while it is still buffered in memory. A crash can lose changes that a live watch already delivered. Use a slot when delivery needs to wait for durability.

## When a reader falls behind

An ordinary watch shares a bounded live history with the table's other watches. The server also limits unsent data on each connection to its share of `feed_buffer_bytes`. If the next change no longer fits or the reader falls behind retained history, the server sends `resync` when the socket can make progress. Several changes may arrive together, each with its own revision. Revision gaps alone are normal.
On `resync`, keep reading the same connection and [rebuild your state](FEED_RESUME.md#rebuild-after-resync) from the writer. A later `progress` cannot recover the skipped changes. Use a durable slot if you need to replay individual changes or messages across interruptions, and monitor its retention limit in SHOW SLOTS.

## Save and resume a position

A position pairs a table epoch with an unsigned revision. Revisions can have gaps. Recreating or restoring a table gives it a new epoch. RENAME keeps the epoch, and SWAP moves it with the data. Pass the position of your last applied event to `WATCH world AFTER <epoch> <revision>`. The CLI uses `--after "$epoch:$revision"`.

Ordinary watches replay only retained live history. After an unclean shutdown of a `relaxed` table, a position that might include lost writes requests resync even in the same epoch. The resync can report the same revision as the requested position. Keep the watch open while rebuilding. A restored fork remains eligible when the server can prove its prefix is complete. Backups preserve state at the cut and omit catch-up history. A resync push means the position cannot be continued. It carries the immediate parent epoch and fork revision when the table has lineage. If an area restore discarded chunk state or `SKIP DAMAGED` omitted chunks from that table, consumers from the backed-up epoch must rebuild.

Create the slot before the changes you want to retain. Creating or dropping a slot requires table ADMIN. With SCRAM, the creator owns the slot by default. Watching another user's slot requires READ on the table and ADMIN on `*`.

```cql
CREATE SLOT 'consumer' ON world
SHOW SLOTS ON world
```

```sh
chunk-cli --uri "$CHUNKDB_URI" watch world --slot consumer
```

A slot delivers only through its durable frontier, including in relaxed mode. A manual slot watch starts at the later of its lowest held ACK and a valid AFTER position. AFTER leaves the ACK unchanged. Restore and SWAP mark slots for resync on attach without AFTER until an ACK advances them. TAKEOVER saves the old watch's accepted ACK and closes it before the new watch attaches.

Persist your applied epoch and revision with your output before sending `ACK revision` on a manual slot connection. A [member watch](reference/feed/member-groups.md) sends `ACK revision GENERATION 'token'` with the generation from its WATCH reply. The accepted WATCH start position is eligible immediately, including when AFTER moves it forward. A fully sent change, chunks or progress push can raise that upper bound. ACKs must be monotonic. Schema and resync do not raise the bound. A successful ACK sends no reply. Persistence is asynchronous, so a crash can replay events. UNWATCH waits for persistence of that watch's accepted ACK before returning OK. The CLI acknowledges after printing. ACKs count toward the user's `statements_per_sec` limit, so acknowledge batches when that limit is set.

`ACK TIMEOUT 30000` closes a slot watch if its oldest fully sent mutation remains unacknowledged for 30 seconds. Progress can be acknowledged after all earlier mutations are applied. It does not start or extend the deadline. Use [Resume a consumer](FEED_RESUME.md) to rebuild after resync or reconstruct a lost slot.

### Share a slot across workers

```cql
CREATE SLOT 'workers' ON world PARTITIONS 2
WATCH world SLOT 'workers' PARTITION 0
```

The `slot_partitions` HELLO feature exposes partitioned slots. Each chunk is assigned to a fixed partition by its coordinates. A manual watch holds all partitions when PARTITION is omitted. Pass a subset on each worker's connection. Without AFTER the watch starts at the lowest saved ACK of the partitions it holds and skips each partition's changes through its own ACK. For automatic assignment, join a [member group](reference/feed/member-groups.md) with `WATCH world SLOT 'workers' MEMBER 'worker_a' ACK TIMEOUT 30000` instead of claiming partitions manually.

Store applied positions per partition. AFTER is one bound for the whole watch. If partition 0 is applied through 100 and partition 1 through 40, resume both from 40 and deduplicate per partition. ACK raises every held partition through the acknowledged revision. SHOW SLOTS lists the individual ACKs. The lowest ACK across the slot controls retention.

TAKEOVER reserves the requested partitions. It saves the current holder's accepted ACK and closes that watch, releasing its partitions. If several watches hold the requested set, or a handoff already reserved part of it, TAKEOVER returns SLOT_BUSY. An authorized takeover can target a watch as soon as its WATCH success reply arrives.

## Select areas and change forms

AREA matches the union of up to 64 inclusive ranges in chunk coordinates. Give x and y for a 2D table and x, y and z for a 3D table. On an ordinary table watch, send `WATCH AREA 0 0 TO 3 3, AREA 8 8 TO 9 9` on the watch connection. The reply follows old-area output and gives the boundary for later pushes. Fetch a baseline for newly included chunks.

A slot's AREA, COLUMNS, CHANNEL, NO BEFORE and CHUNKS options are fixed at creation and inherited on attach. Column projections follow stable IDs through renames. Dropping a projected column makes the slot lost. NO BEFORE replaces before rows with null. CHUNKS sends full post-commit forms in the selected projection, using null for a deleted chunk. Ordinary and unpartitioned CHUNKS watches may merge while lagging. A partitioned CHUNKS watch keeps each matching commit's revision. Every CHUNKS watch sends matching tagged commits individually.

With the `watch_channel` HELLO capability, `CHANNEL 'world.updated'` selects commits publishing on that channel in WATCH or CREATE SLOT. A matching commit carries its data and message, subject to the other filters. An ordinary CHUNKS resume resyncs if a matching retained commit lacks complete forms. A durable slot can use its retained archive prefix.

Progress advances through filtered-out revisions. Acknowledge it once up to date to release retained history, including commits skipped by AREA or CHANNEL. Inspect `acked`, `revision`, `retained_bytes` and `lost_reason` in SHOW SLOTS. Ordinary watches resync when live history runs out. Slots become lost if they exceed `slot_max_bytes`. A slot event that cannot fit within `feed_buffer_bytes` fails with OUT_OF_RANGE. See [Feed limits](SERVER_FLAGS.md#transactions-and-change-feed) for live, output and retention settings.

## Watch the catalog

Run `WATCH CATALOG` on a dedicated connection to a server started without `--read-only`. It requires MONITOR or ADMIN on `*`. Users, grants and slot owners require MANAGES USERS. Without AFTER, the first push describes the available records. The `snapshot` marker certifies table names and epochs. A push marked `incomplete` can be missing tables. Temporarily unreadable slots can be absent even from a table snapshot and follow in a later `delta`. Slot ACKs and lag stay out of this feed.

Resume with `WATCH CATALOG AFTER <epoch> <revision>` using the last applied catalog event or progress. When that position is retained, apply later deltas to the saved catalog. Only the current position can resume after restart. On resync, rebuild from the next `snapshot` and apply later deltas. If the frame after resync is marked `incomplete`, watch again after the catalog settles. Start without AFTER if your MANAGES USERS right changed or the data directory came from a filesystem rollback or cold copy.

## Publish a message with a write

```cql
SET BLOCK 0 0 IN world kind = 2 PUBLISH 'world.updated' 'new kind'
```

With `messages` enabled, SET BLOCK, DELETE BLOCK and SET CHUNK can append PUBLISH. A commit can publish one message of up to 16384 bytes, even when its data are unchanged. A rejected conditional write or a rolled-back transaction publishes nothing. The message follows the data's durability and appears in a trailing `messages` array in the commit's change or chunks push. CHUNKS keeps message pushes separate. AREA drops a message along with a push that keeps no matching rows, chunk-column changes or chunk forms. A partitioned watch can receive the message on each matching fragment of the same commit. Replay requires retained history. Rebuilding table state cannot recover discarded messages.

## Replicate a table

`WATCH world REPLICATION` streams a table for mirroring with live history and requires REPLICATION on `*`. Resume with AFTER while capture still holds the follower's epoch and position. Applications forward its pushes to follower APPLY, send the parts of a cross-table transaction together with APPLY GROUP, and stop at a gap. A `resync` requires a new baseline. Backup and WAL archive restore create a new epoch. See [Resume or rebuild](REPLICATION.md#resume-or-rebuild) and [Replication watch](reference/feed/watch-replication.md#watch-replication).

See [Feed statements](reference/FEED.md), the [wire format](protocol/watch-and-durable-slots.md#watch-and-durable-slots), and [Operations](OPERATIONS.md).
