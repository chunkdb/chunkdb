# Transaction snapshots and commits

The server implements everything on this page. The [transaction guide](../TRANSACTIONS.md) defines statements and limits; [storage](../storage-format/transaction-intents.md) defines checked transaction intents.

## Snapshot history

The first executable statement registers a [directory snapshot vector](TRANSACTION_SNAPSHOT_VECTOR.md).
Reads combine the captured revision of their table with private block edits and whole-chunk copies of that table.
Plain writers retain previous chunk states while registered snapshots need them.
History registration and checks are serialized, and the history lock is innermost: no chunk loading or locking occurs under it.
Expiry, history pressure, table generation changes and conflicting row preimages or chunk revisions terminate a transaction with CONFLICT.

A conflicting COMMIT ends the transaction. A conflict during an earlier statement leaves the connection in the aborted state until COMMIT or ROLLBACK, so pipelined statements cannot run outside it.

The directory capture certifies that every write through each admitted revision has completed. A scan at a direct store snapshot can still wait for its producer bounds to clear. Writers wake a counted waiter when they clear a bound, and the snapshot deadline and statement stop end the wait. COMMIT clears its bound once its outcome is settled, before intent removal and inline checkpoints.

SCAN CHUNKS in a READ ONLY transaction visits coordinates populated now or changed after the snapshot. It releases the index lock between batches and reads each chunk at the snapshot. Writers publish the revision before removing a coordinate from the populated set.

READ ONLY keeps no chunk read set. COMMIT checks the identity and registration of each touched snapshot before ending it.

Writes count the states they copy for open snapshots, and their bytes, under the history lock; with no snapshot registered they copy nothing.

## Durable commit

Commit leases the touched tables and loads and pins all read and written chunks. It locks them in epoch and coordinate order, with read-only chunks shared, through publication.
It rechecks snapshot registration and whole-chunk dependencies, then rebases [block deltas](TRANSACTION_BLOCK_DELTAS.md) against the locked current chunks.
Chunk and area reads and writes merge any private block edits into the transaction's whole-chunk view.
The rebased rows receive any commit-time defaults and pass pending schema and CHECK validation before staging.
COMMIT establishes durable previous WAL boundaries and reserves one revision and time per changed table.
The [physical stage](TRANSACTION_BLOCK_STAGING.md) samples registered snapshots after revision allocation and charges replacement buffers, edits and any history reservation to the transaction.
A synced rollback intent lists those boundaries before any new frame is appended. Multi-table commits serialize on one [directory slot](../storage-format/transaction-intents.md#cross-table-decisions), and hold the whole lock set through installation of all WALs. Read validation does not flush relaxed inputs. [Durability](../durability/transaction-inputs.md)
Every changed chunk receives one synced frame. Publishing the committed intent commits them all before prepared swaps and byte edits expose their new states.
Rollback truncates to the recorded boundaries. A failed group repair fences the participants until writer restart.
Cleanup after durable commit cannot turn success into rejection; an ambiguous durability decision reports an unknown outcome.
Recovery is idempotent. A read-only opener leaves a pending directory decision alone and relies on each table's snapshot generation.
Feed publication groups each table’s frames under its own revision. Producer bounds remain in place until all participants have published.

Limits bound duration, chunk counts, snapshot bookkeeping, private state, sparse commit staging and retained history. [Server flags](../SERVER_FLAGS.md) lists defaults.
Plain reads remain per chunk; only transaction reads provide a common snapshot across those chunks.
