# Shared maintenance pool

Relates to #160.

A data directory shares one lazily started pool through its existing `StoreResources`.
`--maintenance-workers` selects its positive worker count, with a default of eight.
Standalone stores sharing the same resources use the same pool.
Read-only opening starts no maintenance work.

## Scheduling and ownership

Each writable store registers one reusable job when background maintenance, relaxed checkpoint scheduling or the cache byte limit requires it.
A ready job appears once in a FIFO queue and runs on at most one worker.
One turn processes one checkpoint or one eviction pass, then joins the queue tail if work remains.
A busy table therefore cannot repeatedly run ahead of another ready table.
A table with an `expire_column` also has an expiry job, whether or not background maintenance is enabled; the catalog requests a sweep of it about a second after the previous one ended, never two at once, and one turn is one pass over at most 64 populated chunks.
In a directory with synchronous writes these jobs have a one-worker pool of their own, because each deletion waits for its application, which can wait for a queued checkpoint.
An expiry turn takes its table lease without waiting and skips the table while it is busy, so a sweep never waits for a schema change, drop or reopen; they wait at most for the lease of the running turn, a pass over at most 64 chunks.
The queue limit governs synced paths that can fall back to an inline checkpoint and compaction requests for evicted chunks. Relaxed writes using the default server policy retain one queued entry per resident chunk even when that queue is full. The chunk remembers its queued entry under its own lock, so later writes skip queue admission. Eviction removes the queued entry after draining the chunk's WAL batch.
Ready-queue publication allocates no memory after job registration.

A store publishes its queue change and scheduling notification under its maintenance mutex.
Stopping maintenance closes admission under that mutex, removes the pending pool turn and waits for at most the running turn. The store retains its checkpoint queue while maintenance is paused, including any due suffix left by the running checkpoint. Restarting maintenance on that store resubmits the queue.
A dropped or replaced store discards its queued entries. Clean close flushes pending WAL batches and syncs the existing relaxed artifacts. Reopen replays those files, so shutdown needs no queue drain. Continuous archiving keeps its separate shutdown seal.
Feature activation, migrations and table recovery use their existing stop and restart boundaries.
Scheduler locks are never held while a callback takes store, chunk or catalog locks.
Pool destruction drains accepted jobs and joins its workers.

## Checkpoint file work

The server queues due relaxed checkpoints by default. This policy also moves due compaction of a replayed WAL off the eviction caller. An evicted chunk can use the bounded queue for compaction. Its flushed WAL remains replayable if that queue is full. `--foreground-relaxed-checkpoints` switches back to inline scheduling without changing eviction admission or clock reservation.

In relaxed mode a background checkpoint writes and syncs the chunk image and removes the WAL without holding the chunk lock.
It takes the image, closes the WAL stream and marks the chunk under the lock, and clears the mark when it has retaken the lock.
While the mark is set, ordinary block writes, full replacements and unconditional SET CHUNK BLOCKS change memory and the batch. Metadata, projected SET CHUNK and conditional writes sync the chunk's files first, so they wait for the mark.
Its group-commit flush and checkpoint check wait for the checkpoint, which runs both when it ends.
A write waits for the worker when the queued backlog reaches the hard bound of four checkpoint intervals or four WAL thresholds. While an image is publishing with the chunk lock released, only the updates and bytes after the captured image count toward the bound. A multi-chunk transaction releases its earlier chunk locks before waiting for queued work, then acquires its locks again in order before validation. An expiry sweep leaves a queued chunk at its bound for a later sweep so the checkpoint can use the same pool.
Expiry also skips a chunk when index write admission is busy. An indexed writer may hold that admission while waiting for a checkpoint that the same worker must run.
At the bound after a checkpoint failure, the relaxed path can report that error and schedule another worker attempt before applying a new mutation. A pending or active exclusive backup admission wakes queued writers so they can continue through the WAL.
The chunk lock protects the stored failure details through recording, reporting and clearing them. The store records the error type, I/O code, sync fence flag and write outcome stage before allocating space for diagnostics. If that allocation fails, the writer gets the original error type with a generic message. An allocation failure in the checkpoint failure log does not replace the error either. Each rejected writer owns its exception message, so a retry can replace the recorded failure while the caller handles the error.
Transactions, conditional writes, barriers, eviction, reopen and shutdown flushes, feed-slot syncs and the checkpoints of tombstone compaction wait for the mark before they touch the chunk's files.
A statement waiting for the mark before its decision stops when it is cancelled, killed or times out, also while it retakes the chunk lock, and reports that it did not apply; background and cleanup paths wait without a stop.
Exclusive table admission does not stop maintenance, so compaction waits like any other path.
Backup takes exclusive maintenance admission through each table's link step. A worker acquires shared admission before dequeuing and taking the chunk lock. If the gate is closed it leaves the checkpoint queued and can run an eviction pass. The gate notifies the task when exclusive admission releases or the last exclusive waiter cancels.
Feed-slot creation stops maintenance before it prepares its baseline. The first slot's baseline can still require checkpointing the pre-slot WALs to establish an exact archive boundary.
The checkpoint holds the publish lock from before the image write until the WAL is removed, so barrier drains and the durability floor order with it as before.
Synced durability modes and tables with a feed archive keep the whole checkpoint under the chunk lock, because their writes need the files.
A chunk without present blocks or non-default chunk columns is collected under the lock too, so its strict WAL flush and tombstone publication never run without it.
The image, with its chunk columns, version and commit time, is serialized under the lock; the window reads no chunk state.
A write that empties the chunk during the window goes to the next WAL, and the checkpoint the ending one schedules collects it.

Holding the chunk lock through the syncs made a writer that revisited the chunk wait for them.
With fewer workers than tables, those waits came one after another, and writes ran at the checkpoint rate.

## WAL barriers

`FLUSH WAL` snapshots the catalog and acquires each table lease before submitting its barrier.
A worker never waits to acquire a table lease, which avoids occupying the pool behind a schema operation that is itself draining maintenance.
Each submitted barrier owns only its table lease and releases it within its turn.
The caller keeps its catalog snapshot until every submitted barrier ends, so a table dropped meanwhile is destroyed by the caller or the drop, never on a worker.
A worker releases its reference to a job before waiters can see the end of the turn.
All submitted tables are awaited, including when one barrier fails.
The first failure in catalog order is returned after the other submitted barriers finish.
The per-store barrier and directory-sync rules remain unchanged.

## Validation

Deterministic scheduler gates cover FIFO fairness, worker concurrency, coalesced notification, drain and shutdown.
Catalog tests cover simultaneous table barriers, failure propagation, and dropping or reopening a table while a barrier holds its lease.
A catalog test with one worker drops a table during its barrier and closes the catalog while that worker is still between turns.
Existing checkpoint, eviction, backup, migration, feature-activation and crash suites cover the store lifecycle boundaries.
Measurements use 1, 100 and 1,000 tables and record process threads, memory, barrier latency and write throughput on the benchmark server.
A store regression test pauses a background checkpoint before its WAL removal and requires writes to that chunk to return, up to the hard bound, and to survive a reopen.
Chunk-model tests pause it the same way and run every SET CHUNK form and a transaction in two and three dimensions, an emptying write, tombstone compaction, backup and feed-slot creation against it.
A separate test pauses the retry while it logs a failure, before it replaces the saved error. It resumes the worker either during the writer's catch or after it. In the first case the writer checks its exception again after replacement and the next refused write must report the retry's error. Both schedules cover disk-full and WAL-removal failures in both orders.
A protocol test makes allocation fail while logging and while recording an image write failure and checks that the next write returns `DISK_FULL reason=disk_full` without changing the revision or block value.

## Measurements

`chunkdb_maintenance_bench` with 200,000 writes, `checkpoint_update_interval` 32 and the initial barrier, so every checkpoint syncs; three runs of each case on a Ryzen 5 4600H with ext4 on a SATA SSD ([rows](../../bench/artifacts/manual-runs/maintenance-pool-20261112-linux-rows.txt), [conditions](../../bench/artifacts/manual-runs/maintenance-pool-20261112-linux-metadata.txt)).
Writes per second at 100 tables: one thread per table 130,843, 131,207 and 135,005; the pool with two workers 44,922, 46,368 and 47,552; with eight workers 111,046, 116,710 and 116,894.
At 1,000 tables: one thread per table 143,513, 148,152 and 82,565; two workers 48,518, 50,652 and 50,889; eight workers 111,105, 112,123 and 116,515.
At one table: one thread per table 19,134, 4,795 and 5,500; two workers 32,010, 32,450 and 5,864; eight workers 28,938, 29,367 and 6,134.
Process threads at 1,000 tables: 1,002 with one thread per table, 4 with two workers and 10 with eight; peak resident memory 51 MiB against 33 and 34 MiB.
Dirty FLUSH WAL p50 at 1,000 tables: 1,257, 1,234 and 1,271 ms with one thread per table; 712, 707 and 705 ms with two workers; 406, 401 and 411 ms with eight.
The paired hot-path budget of the same window met no regression criterion: relaxed medians were -1.28% to -0.24% and fsync-wal -0.10% to +1.03%.

The default is eight workers: in this case, where every checkpoint syncs, two workers write about a third of what one thread per table writes, and eight write 78% to 89% of it with ten threads.
Sustained synced checkpoints are bounded by worker count divided by sync latency; writes beyond what that absorbs within the hard bound wait for or run their chunk's checkpoint.
