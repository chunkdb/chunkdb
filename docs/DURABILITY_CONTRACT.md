# Durability

Durability means an acknowledged change survives a crash or power loss.
Each table records its durability mode.
Your filesystem and device must honor the required sync and atomic publication operations.

Restore publishes its checked successor clock and immediate-parent lineage inside a guarded private copy before exposing the new epoch.
An ordinary table that takes a name by RESTORE TABLE, SWAP TABLES or RENAME TO records a name floor above every chunk version a table of that name gave before, synced before the name changes, and opens its version clock above it.
Each written chunk of an ordinary table reports the higher of its stored revision and the name floor, so IF VERSION refuses a version from an earlier table of the name and accepts the token from a fresh read while its version still matches.
Follower tables retain the primary's revisions and take data writes through APPLY.
Revisions used as positions keep their stored values: SCAN CHUNKS SINCE, feed and slot positions, the versions in feed entries, lineage fork revisions and the catalog revision.
Committed revisions keep their values; missing chunks after a later crash do not prove that replay history remains available.

## Guarantees

| Operation | Success guarantees |
| --- | --- |
| Ordinary write, relaxed | Applied in memory; power loss can lose acknowledged writes, and a process crash can lose those not yet written to the WAL, up to four checkpoint intervals per chunk while a background checkpoint syncs it. |
| Ordinary write, fsync-wal | The WAL and required directory entries are synced before success; a checkpoint syncs its image and directory before it removes the WAL; a checkpoint that fails leaves the synced WAL in place ([Disk full](#disk-full)). |
| Ordinary write, fsync-checkpoint | The same as fsync-wal. |
| FLUSH WAL, every mode | All writes acknowledged before its arrival are durable in every table. |
| Transaction COMMIT, every mode | All changed chunks commit together durably, or none commit. |
| APPLY of a single-table commit, every mode | All changed chunks commit at the supplied revision and are durable when APPLY succeeds. |
| BACKUP STREAM | A complete stream contains the same cut and inventory as BACKUP TO. Durability of the received file depends on the receiver syncing it and its parent directory. |
| RESTORE TABLE | The restored table is durable and complete under its name, or nothing is published. |
| SWAP TABLES | Writes acknowledged before it are durable, and both names are exchanged durably. |
| ALTER TABLE ... RENAME TO | Writes acknowledged before it are durable, and the table is renamed durably; after a crash it has one of the two names. |

The **WAL**, or write-ahead log, records changes used during recovery.
A **checkpoint** saves a chunk image so recovery can discard earlier log records safely.
Ordinary writes to several chunks are not atomic together; use [Transactions](TRANSACTIONS.md).
A message a write or transaction publishes is stored in its WAL frame, so it has exactly the durability of that write or COMMIT: a crash keeps both or loses both; see [Messages](design/MESSAGES.md).

## Make earlier writes durable

```cql docs-check
CREATE TABLE world (kind u8) CHUNK 2 x 2
SET BLOCK 0 0 IN world kind = 1
FLUSH WAL
```

```output
OK
1
OK
```

FLUSH WAL is a barrier: writes acknowledged after it starts may need another barrier.
Changing a table's durability mode first flushes pending writes.
A later checkpoint cannot discard state protected by a successful barrier.

Clean shutdown attempts pending barrier work and logs failure.
It does not replace receiving a successful explicit FLUSH WAL.
After a crash, a new barrier cannot recover writes already lost.

## Barrier cost

FLUSH WAL and clean shutdown sync each file and directory written without a sync since the previous barrier.
In relaxed mode that is about one sync per chunk written since then, so their time grows with the number of changed chunks.
The syncs run on up to 16 threads per table.
FLUSH WAL schedules table barriers on the shared maintenance pool; `--maintenance-workers` bounds the number of tables flushing concurrently.
If a table fails, the other submitted tables still finish before the error is returned.
Outside Windows, writes and checkpoints continue while they run.
On Windows, a write that checkpoints its chunk or undoes a failed WAL append waits until the syncs end.
Above 65,536 tracked files and directories, a table tracks its changed large-chunk directories (`L_<lx>_<ly>`) instead, and the barrier syncs every file in each of them.
Above 65,536 changed large-chunk directories, the barrier syncs every file and directory of the table.

## Failures

An interrupted BACKUP STREAM without its complete trailer is unusable for restore. A complete input is validated before offline restore publishes its guarded destination.

An ordinary rejected mutation changes nothing, except when its error explicitly reports an unknown write outcome.
An unknown outcome means the durable decision could not be confirmed.
Run RECOVER TABLE on that table, or restart the writer, for recovery before retrying application work.
A failed rollback also requires that recovery before durability-changing operations resume.

Named migrations use a durable decision containing their metadata change and completion record.
After an unknown migration outcome, restart and retry the same name and text.
Checkpoint or collection failures do not silently weaken synced durability.
Malformed WAL headers and interior frames are refused; only crash-shaped incomplete tails are repaired during writer recovery.

Keep `chunkdb.version` and `.chunkdb.initialized` with every table's artifacts.
With both records missing, a writer refuses chunk artifacts or a startup inventory that is capped or unavailable.
It leaves revision and recovery records unchanged; restore a consistent backup, [rebuild the clock](REBUILD_VERSION_CLOCK.md) offline with `chunkdb_admin rebuild-version-clock`, or reinitialize the whole store.
A missing or malformed clock beside a valid initialized marker, or a malformed marker, is also refused and has the same remedies.
Read-only inspection remains available and reports an unknown completed revision as null.

## Catalog revision

With `catalog_revision`, the catalog revision record is synced before a catalog statement changes anything and again before its revision is published to WATCH CATALOG.
A crash between the two moves the next start to a new revision, so a published revision never names two catalog states; see [catalog revision](design/CATALOG_REVISION.md).
A filesystem rollback or a cold copy of the data directory keeps the catalog epoch, so a consumer must not resume against it with AFTER.

WATCH CATALOG waits for overlapping decisions to settle before publishing their combined delta. A namespace operation whose durability or final names are unresolved stays fenced. Initial and replacement inventories wait for readable table and slot records. Recovery syncs the visible namespace and the feed publishes the settled inventory after the affected names have recovered.

APPLY CATALOG commits each table creation, rename, swap or drop at its ordinary DDL boundary. It excludes concurrent local name changes from reconciliation through position publication. The server syncs changed names before storing the upstream position in `chunkdb.follow` by atomic replace with file and directory sync. It returns that position after both syncs. Catalog progress pushes also store their position durably. An exclusive writer syncs the directory before treating a position recovered after a process restart as saved.

A crash or I/O failure can leave a prefix of the table changes visible at the previous applied position. Resume from that position and replay the event. The receiver matches by epoch, so it preserves tables already created or moved by that event. The receiver refuses further replay if it cannot read a valid position record.

Cross-table data commits through APPLY GROUP depend on an active commit-group owner and grouped WAL recovery. This build refuses APPLY GROUP before modifying any table.

## Disk full

An ordinary block or chunk write that answers `DISK_FULL reason=disk_full` is unapplied in every mode.
If its failed append reached the WAL, the WAL is cut back to its prior length before this reply.

| Mode | Writes acknowledged before it |
| --- | --- |
| relaxed | Kept in memory and in the WAL batch; the next batch flush, eviction or FLUSH WAL writes them again. While writing the batch meets ENOSPC, FLUSH WAL answers DISK_FULL, and a crash before then loses them. |
| fsync-wal, fsync-checkpoint | Already durable. |

If writing or closing a COMMIT WAL frame reports ENOSPC and rollback succeeds, COMMIT answers `DISK_FULL reason=disk_full` in every mode and leaves the transaction unapplied.
A checkpoint image that cannot be written leaves the chunk's image and WAL as they were; the write that started the checkpoint stays acknowledged, in fsync-checkpoint mode too, the server log reports the failure, and a later write or eviction tries again.
The WAL grows until a checkpoint succeeds.
A recoverable ENOSPC during WAL append or checkpoint image creation leaves the table serving.
A WAL that a backup on the same file system hard-links is cut back by writing a shortened copy, which itself needs free space.
When a WAL cannot be cut back, the table refuses changes until RECOVER TABLE or a restart.
An ordinary write whose records may remain answers OUTCOME_UNKNOWN.
A COMMIT answers INTERNAL and is unapplied because recovery removes its records.
A statement whose eviction of a chunk from its own table could not cut back the WAL answers INTERNAL and is also unapplied.
A failed file or directory sync during FLUSH WAL leaves the table refusing changes until RECOVER TABLE or a restart, since a retried sync can succeed after the system dropped the unwritten data.
The table's error is `OUTCOME_UNKNOWN stage=barrier_sync`, or `OUTCOME_UNKNOWN stage=wal_append_repair` if the WAL cutback also fails.
FLUSH WAL waits for barriers on all serving tables, even after a failure, and reports an unknown outcome with its `table` name before any definite error.
SWAP TABLES stops at its first failed barrier before exchanging the names and reports `table` if that barrier's outcome is unknown.

Set `--min-free-disk-bytes` to refuse writes before the disk fills, and the table option `max_disk_bytes` to bound one table; see [Server flags](SERVER_FLAGS.md#disk-space).

## Replication watch

WATCH REPLICATION delivers commits at the live completed frontier, with the producing operation's durability. Collection and compaction pushes follow publication of their coordinate-index decisions and have separate live revisions for AFTER.
If a published maintenance decision cannot be assigned a replication entry, the replication watch requires a resync. The durable decision and ordinary feed frontier keep their existing guarantees.
Replication history is in memory. A requested position outside that history requires rebuilding from a copy. APPLY makes each received single-table commit durable on success.

## Platforms and scope

- Linux uses fdatasync where applicable, with fsync fallback and directory fsync.
- macOS requests F_FULLFSYNC and falls back to fsync for unsupported operations.
- Windows requires FlushFileBuffers and the directory-sync capability used by publication and snapshot bookkeeping.
- Required atomic publication or sync failures return errors, including required Windows bookkeeping in relaxed mode.
- On Linux and macOS, SWAP TABLES requires an atomic directory exchange and syncs `tables/` before acknowledging success.
- On Windows, SWAP TABLES requires the exclusive writer lock. It syncs a guard record before moving either table, syncs the completed moves, then removes the record and syncs its removal before acknowledging success.

On Windows, a crash before guard publication leaves both names as they were. A guard that survives a crash tells the next writer to finish the swap by table identity before it opens any tables.
An error before publication or a failed first move whose guard was durably removed leaves the tables under their old names. A failure that leaves the outcome unresolved fences both names. RECOVER TABLE on either name finishes a retained guard and opens that name. Restarting opens both.
Read-only and multi-process starts refuse a pending guard, and `chunkdb_verify` reports it as recovery pending or damaged.

`chunkdb_verify` inspects files without modifying them. A writer start performs recovery.
See [Storage format](STORAGE_FORMAT.md), [Backup and restore](BACKUP.md), and [Limitations](KNOWN_LIMITATIONS.md).
Implementation details are in [Persistence design](design/PERSISTENCE.md).
