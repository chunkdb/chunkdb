# SET BLOCK write path

This note describes what the server does today for a small `SET BLOCK 1 1 IN world id=7` that changes a fixed-width value in a cached chunk.
It assumes a connection after HELLO on a kept worker, no open transaction and no watch.

## Request

The [read path](READ_PATH_COSTS.md#from-bytes-to-a-parsed-statement) describes the common steps. A write with parameters adds these:

- The frame plan parses the statement and looks up each parameter's column to bound its frame.
- A simple SET BLOCK keeps that parse for execution. The parses share a budget of 16777216 bytes. When it is full, execution parses the line again.
- The frame headers and terminators are read in place. Each body is copied once from the input buffer.
- The request reserves payload credit for all its frames before their bodies are kept.

The kept parse carries no right and no layout. Execution checks the right and takes the table lease again.

## Change

1. The engine resolves each column once and encodes the values into scratch space of the thread. Invalid values are refused here, before any chunk is touched.
2. Two registry lookups find the chunk. The writer takes its exclusive lock and waits here if the chunk's checkpoint backlog is at its bound.
3. It copies the affected bytes and compares them. A write that changes nothing returns the current version, and logs nothing.
4. CHECK constraints run on the changed block.
5. The writer publishes its lower revision bound, then takes a revision with one compare-and-swap on the version clock.
6. It adds one frame to the chunk's WAL batch: header, metadata, the changed spans and any changed text or bytes.
7. After the last cancellation check the statement enters its decision.
8. The new state, its revision and the coordinate index entry are published under the chunk lock.

An open snapshot can require a copy of the earlier chunk state between steps 5 and 6. An active watch captures the earlier row and the frame.

## Durability

| Case | Before the reply |
| --- | --- |
| Relaxed, batch below `wal_group_commit_updates` | Nothing is written to a file. |
| Relaxed, batch full | The batch is appended to the WAL. The file is recorded as unsynced for the next barrier. |
| Native `fsync-wal` and `fsync-checkpoint` | The frame is appended and its file synced. A new file also needs its directory synced. |
| Shared durability log | The frame goes to the chunk's WAL and to the [table's shared log](WAL_FLUSH_SHARING.md). One sync covers all frames of a group. |

An append uses the open stream of the chunk, or opens one from the shared pool. It records the coordinate in the snapshot change ring for read-only processes.
A due checkpoint of a relaxed table goes to the [maintenance pool](MAINTENANCE_POOL.md#checkpoint-file-work). `--foreground-relaxed-checkpoints` runs it on the writer.

The version clock reserves revisions in durable ranges: 1048576 for a relaxed table and 65536 for a synced one. A background write extends the range when half of it is left. A writer waits only when the range is used up. While it waits, it raises its revision bound to the earliest token it can still take and wakes the feed sender and completion waiters, so it does not hold back finished revisions.

## Reply

The revision is formatted straight into the reply. The worker releases the chunk lock and the lease before it sends.

## Measure it

Run `world`, `canvas` and `simulation` in both durability modes and compare paired builds. [Request latency](REQUEST_LATENCY.md#collect-stage-timings) lists the stages, and the [benchmark guide](../../bench/README.md) lists the counters.

Sources: [frame decoding](../../src/request_framing.cpp), [execution](../../src/engine_cql.cpp), [block writes](../../src/block_ops.cpp), [WAL writer](../../src/wal_writer.cpp), [version clock](../../src/version_clock.cpp), [checkpoints](../../src/checkpoint.cpp).
