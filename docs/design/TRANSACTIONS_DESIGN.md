# Transaction snapshots and commits
The [transaction guide](../TRANSACTIONS.md) defines statements and limits; [storage](../STORAGE_FORMAT.md) defines checked transaction intents.

## Snapshot history

The first executable statement registers a [directory snapshot vector](TRANSACTION_SNAPSHOT_VECTOR.md).
Reads combine the captured revision of their table with any private written-chunk copies of that table. Other sessions cannot see those copies.
Plain writers retain previous chunk states while registered snapshots need them.
History registration and checks are serialized, and the history lock is innermost: no chunk loading or locking occurs under it.
Expiry, history pressure, table generation changes and conflicting chunk revisions terminate a transaction with CONFLICT.
The aborted state remains on the connection until COMMIT or ROLLBACK so pipelined statements cannot run outside it.
The directory capture certifies that every write through each admitted revision has completed. A scan at a direct store snapshot can still wait for its producer bounds to clear. Writers wake a counted waiter when they clear a bound, and the snapshot deadline and statement stop end the wait. COMMIT clears its bound once its outcome is settled, before intent removal and inline checkpoints.
Its SCAN CHUNKS pages take the coordinates populated now or changed after the snapshot, releasing the index lock between batches, and read each at the snapshot; a write publishes the revision before it removes a coordinate from the populated set.
It keeps no chunk read set. COMMIT checks the identity and registration of each touched snapshot before ending it.
Writes count the states they copy for open snapshots, and their bytes, under the history lock; with no snapshot registered they copy nothing.

## Durable commit

Commit leases the touched tables and loads and pins all read and written chunks. It locks them in epoch and coordinate order, with read-only chunks shared, through publication.
It rechecks snapshot registration and conflicts, establishes durable previous WAL boundaries, and reserves one revision/time for changed chunks.
A synced rollback intent lists those boundaries before any new frame is appended. Read validation does not flush relaxed inputs. See [Durability](../DURABILITY_CONTRACT.md).
Every changed chunk receives one synced frame; publishing a synced committed intent commits them all before memory swaps expose their new states.
Rollback truncates to the recorded boundaries; failed repair pins affected chunks and fences writes until RECOVER TABLE or a restart.
Cleanup after durable commit cannot turn success into rejection; an ambiguous durability decision reports an unknown outcome.
Recovery is idempotent and read-only observers obey the decision without modifying files.
Feed publication groups the frames under one revision and completes postcommit bookkeeping before releasing its producer bound.

Limits bound duration, chunk counts, snapshot bookkeeping, private writes and retained history. [Server flags](../SERVER_FLAGS.md) lists defaults.
Plain reads remain per chunk; only transaction reads provide a common snapshot across those chunks.
