# Concurrency invariants

The server keeps these invariants. The public contracts are [transactions](../TRANSACTIONS.md), [durability](../DURABILITY_CONTRACT.md), [change feed](../CHANGE_FEED.md) and [backup](../BACKUP.md).

## Locking and ownership

One writer process owns a data directory. The library option `allow_multiple_processes` skips the lock and does not make several writers safe.
Catalog leases keep table stores alive through statements; DDL drains leases before replacement.
Plain mutations hold one chunk payload lock; transaction commits take all required locks in coordinate order.
The payload lock records ownership, waiting writers and registered waiters in one atomic word.
An acquire observes earlier releases through atomic read-modify-write operations on that word.
Queued writers close shared admission. A waiter registers before rechecking the state, and a release that sees registered waiters synchronizes with the wait mutex before notifying them.
Stop-aware waits and deadlines use that mutex and the condition variable. They check for a stop or expiration before registration and before each acquisition attempt. An acquire that races with a stop or deadline releases ownership and notifies before returning failure.
The history mutex is innermost and never causes chunk loading or locking while held.
WAL stream-pool closure skips chunks already locked by the calling commit.
Shared cache eviction does not hold a victim chunk's lock while waiting for metadata maintenance admission.
Eviction flushes and checkpoints a victim under its chunk lock alone, so loads of other chunks in its large chunk do not wait for it.
While the table has feed slots, a load records the WAL prefix under the checkpoint publish lock, which a checkpoint holds across its syncs, so a load of a sibling still waits for that step.
Eviction removes the victim under the large-chunk lock only if no one used it after the flush, bumping the removal counter the no-cache read checks just before; until then a load of the victim gets the same cached object.

The catalog directory, store registry and WAL boundary sync completion use `CheckedSharedMutex`.
When MinGW libstdc++ selects a pthread read-write lock with a static initializer, the wrapper uses `SRWLOCK_INIT` to initialize a Windows SRW lock in place in every build configuration.
Its implementation includes the Windows SDK privately so the SDK macros stay out of engine headers.
This avoids the winpthreads lazy initialization window in which a concurrent reader can see a null lock handle and receive `EINVAL`. An SRW lock requires no teardown.
Store registration already acquires the registry lock exclusively before a new store becomes available to workers.
A new store's WAL boundary mutex can see its first shared acquisitions from concurrent transactions.
Debug and default unconfigured builds additionally check exclusive ownership.
An acquisition by the exclusive owner names the mutex and operation before aborting at the ownership check.

## Metadata and durability

DDL and migrations share table-before-catalog admission and recheck catalog health after waiting; named migrations also enter the backup metadata gate.
Backup maintenance admission excludes checkpoint replacement, collection and archival while pinning files.
Checkpoint attempts defer rather than wait for that gate while holding chunk locks.
Catalog/user/table ordering avoids holding user metadata locks across table-drain waits.
Failed post-decision recovery fences new work until restart.
RECOVER TABLE enters the backup metadata gate like named migrations, then takes DROP's admission: the table first, waiting for its statements, then the catalog.

Mapped snapshot generations bracket persisted transitions; read-only processes never repair state and accept only unchanged writer sessions and even counters.
Required sync errors propagate or fence the store; Windows capability failures do not silently weaken the durability contract.
See [storage](../storage-format/transaction-intents.md) for rollback and commit records.

## Producer order and feed

Writers publish a per-thread lower bound before revision reservation and retain it through completion, including transaction postcommit work.
The feed watermark excludes all incomplete lower revisions; sender queues merge completed changes in revision order.
Transactions emit one whole change, optionally clipped by chunk-coordinate areas.
Live buffers and network output are bounded; ordinary watches resynchronize and slots catch up through durable archives.
Slot frontiers and persisted acknowledgements never exceed completed durable work.
Socket/TLS ownership moves to feed I/O only after WATCH admission, and teardown releases slot ownership before a subsequent watch can use it.
