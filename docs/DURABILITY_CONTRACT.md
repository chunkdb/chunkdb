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
| Ordinary write, fsync-wal | The WAL and required directory entries are synced before success. A checkpoint syncs its image and directory before it removes the WAL. Failure to write or publish the image leaves the synced WAL in place ([Disk full](#disk-full)). |
| Ordinary write, fsync-checkpoint | The same as fsync-wal. |
| FLUSH WAL, every mode | All writes acknowledged before its arrival are durable in every table. |
| Transaction COMMIT, every mode | All changed chunks commit together durably, or none commit. |
| Multi-table backup | Captures one cut across table data and includes committed transactions whole. Later writes can continue while pinned files are copied. |
| BACKUP STREAM | A complete stream contains the same cut and inventory as BACKUP TO. Durability of the received file depends on the receiver syncing it and its parent directory. |
| RESTORE TABLE, `chunkdb_restore --table` | The restored table is durable and complete under its name, or nothing is published. |
| SWAP TABLES | Writes acknowledged before it are durable, and both names are exchanged durably. |
| ALTER TABLE ... RENAME TO | Writes acknowledged before it are durable, and the table is renamed durably. After a crash it has one of the two names, with the grants on that name. |
| `chunkdb_admin quarantine` | The chunk's files and their record are synced in the quarantine entry before the WAL, then the image, leave the table; a crash leaves the chunk whole, without its WAL, or gone, and a rerun finishes. |
| DROP TABLE | The table and the grants on its name are gone durably. After a crash either both remain or neither does. |

The **WAL**, or write-ahead log, records changes used during recovery.
A **checkpoint** saves a chunk image so recovery can discard earlier log records safely.
A checkpoint publishing a changed coordinate-index count syncs the image and its directory even in relaxed mode, then replaces and syncs the chunk's count file before removing or archiving the WAL. Recovery derives the live count from committed chunk state. A count-file publication failure, including a directory-sync failure after replacement, leaves any WAL in place and allows the table to keep serving. The next checkpoint retries publication or collects the empty chunk.
Ordinary writes to several chunks are not atomic together; use [Transactions](TRANSACTIONS.md).
Transaction COMMIT uses synced transaction intents. The commit-group owner remains INACTIVE, and startup replay refuses GROUP frames. [Commit group storage](STORAGE_FORMAT.md#commit-group-owner).
A transaction may read several tables and write one. COMMIT validates the other tables' recorded reads under shared chunk locks and holds those locks through the write table's publication.
DESCRIBE's informational snapshot revision does not add a chunk read dependency.
The write table's transaction intent covers all its changed chunks. A validation conflict occurs before the intent is written.
COMMIT makes its own writes durable. An earlier relaxed write that COMMIT read can still be lost in a crash, including an acknowledged write held in an input table's WAL batch.
To preserve a derived value and its inputs, coordinate with the input writers and run FLUSH WAL after the input writes and before BEGIN. Keep the inputs stable until the first statement captures them, or use a synced durability mode for the input tables.
DROP TABLE, SWAP TABLES and ALTER TABLE … RENAME TO wait for the COMMIT's leases on the affected tables. If a table change wins admission first, a transaction that used the changed table conflicts at COMMIT.
A message a write or transaction publishes is stored in its WAL frame, so it has exactly the durability of that write or COMMIT: a crash keeps both or loses both; see [Messages](design/MESSAGES.md).
A slot's CHANNEL filter is synced with its slot record and applies to live delivery and replay after restart. Filtered commits still count toward retained history, and progress can advance the consumer through them only up to the durable frontier.
A slot can report progress through revisions it has processed while a later commit waits for that frontier. Any earlier merged CHUNKS frame goes out first.

COMMIT validates and prepares rebased block edits under the chunk locks before publishing the rollback intent.
It writes the rebased frames using the same rollback boundaries and installs the prepared edits in memory after the committed intent is published.

## Secondary indexes

CREATE INDEX syncs a private directory's ownership record before publishing the directory under its slot name. It syncs the built index and then publishes the definition with a synced table manifest replacement. DROP INDEX syncs removal of the definition, then renames the owned slot away and syncs its parent before removing its contents and owner.
A crash before definition publication can leave private build files. Writer startup completes private directory creation for a defined index and cleans up unpublished builds and retired slots. A resumed retirement syncs the parent before erasing any files.
If publication is interrupted after manifest replacement and before the directory sync, the server attempts that sync before reopening. A failed live directory sync fences the table and returns OUTCOME_UNKNOWN without settling the catalog mark. RECOVER TABLE first syncs the table directory before reopening it. The catalog clock settles when the last unresolved decision recovers, even without a watcher.
If the synced definition is committed and the table cannot reopen, the server fences the table and returns INTERNAL with `reason=index_ddl_committed`. The committed definition is available for catalog publication.
Both statements require a single writer.

Chunk mutations stage index entries before their durability decision and publish them while the producing chunk locks are still held. Transaction COMMIT and APPLY publish all their changed chunks' index entries in that same commit.
Large mutations may sync an unlisted index run before deciding the chunk write. The run becomes visible to the index only after the chunk decision. Writer recovery discards unlisted runs and obtains the committed state from the chunks and their WAL.
Index runs are derived state. A checkpoint publishes index runs and flushes resident deltas before replacing its chunk's replay base. FLUSH WAL syncs chunk WAL.
Inline eviction keeps the replayable WAL of an indexed victim. Maintenance can reload the chunk and compact it using the normal checkpoint order.
A failure after a checkpoint may have replaced the index manifest can occur after the chunk write was acknowledged. The index refuses later mutations with `reason=index_recovery_required`. RECOVER TABLE syncs the index directory and reopens the layers against recovered chunk state.
A flushed index can cover a revision that relaxed durability later loses. A writer recovers the chunk state first, compares raw stored revisions, and recomputes stale entries or rebuilds a missing or damaged index. If a directory cannot prove ownership, the writer preserves it and rebuilds at a newly recorded location. If index recovery fails, the catalog fences that table and opens the others.
Backups carry the definitions and omit index artifacts. An indexed table can be restored into a single-writer catalog, where it rebuilds its indexes for the restored epoch. An offline clock replacement removes index manifests before issuing a new revision ceiling.
The verifier checks persisted coverage of checkpoints, including retained deletion boundaries. It compares ordered entry digests for revisions that match recovered chunk state. WAL-only revisions whose runs are stale are validated by WAL replay. Missing index manifests are rebuildable warnings.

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

When `WATCH ... SLOT ... TAKEOVER` replaces a watch, the server durably publishes the previous watch's last accepted ACK and closes its connection before replying successfully. See [Feed statements](reference/FEED.md#notes).

Clean shutdown attempts pending barrier work for tables that are still writable and logs failure.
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

## WAL archive

With `--archive-dir` or `--archive-command`, every checkpoint keeps its WAL as a sealed segment, and checkpoints publish their images synced in every mode.
Every `--archive-interval-ms`, at start and at clean shutdown, the server attempts to seal each table: it samples a revision S as backup does, syncs the WALs and checkpoints every chunk whose live WAL holds a change at or below S.
The seal record names busy and fenced tables, carries their last published positions when available, and records new positions for tables that could be sealed.
If the catalog requires journal recovery, an archive pass waits for the restart that completes it.
It ships the sealed segments, then publishes a seal record; a record's revision S for a table means that every change at or below S is in a segment the record or an earlier one of its chain lists, durable in the archive before the record.
The record also holds a time bound taken before S: a change above S has a commit time at or above it, unless it is a conditional or expression write that took its commit time before its revision and was in flight while S was sampled.
Follower tables carry a zero time bound because APPLY records commit times from the primary.
Changes after the newest record are not in the archive yet.
A failed copy or command is retried every interval; until then the files stay in the data directory.
A record is written to the data directory before it ships and becomes the chain's last only after it shipped, so a crash at any step leaves a chain without a fork, and the next start ships what is left.
A dropped table's changes after the last pass before DROP are not archived.
A writer start without archiving ends the chain.

## Failures

An interrupted BACKUP STREAM without its complete trailer is unusable for restore. A stalled buffer can end the stream at its write deadline even after the terminal frame was admitted. A complete input is validated before offline restore publishes its guarded destination.

An ordinary rejected mutation changes nothing, except when its error explicitly reports an unknown write outcome.
An unknown outcome means the durable decision could not be confirmed.
Run RECOVER TABLE on that table, or restart the writer, for recovery before retrying application work.
A failed rollback also requires that recovery before durability-changing operations resume.
Recovery and offline feed replay validate the canonical WAL names in conditional intents and every complete nonzero rollback prefix. Conflicting cuts and aliased archives that extend past a cut refuse admission before recovery changes a WAL or offline replay returns any revisions.
A zero-cut recovery syncs an existing WAL directory before removing its intent, even if a previous attempt already unlinked the WAL.

Named migrations use one durable decision containing the metadata changes and completion record for the whole unit.
A crash before the decision leaves no applied steps or listing for that unit. Writer recovery finishes a surviving decision before serving commands.
SHOW MIGRATIONS snapshots the caller's rights and reads the completed ledger under the same catalog lock. It fails if migration recovery is required. After an unknown migration outcome, restart the writer and retry the same name and text. The retry returns `skipped` if the unit was already recorded and preserves its `applied` history.

Outside MIGRATE, DROP TABLE and RENAME TO journal any grant changes before the directory move that commits them.
Writer recovery writes the grants when the move happened and removes the journal when the table stayed in place.
When grants change, a failure after the move or a failure to remove the journal after a refused move causes the catalog to refuse commands until a writer restart resolves the journal.

Checkpoint or collection failures do not silently weaken synced durability.

A required sync can fail after the kernel has cleared dirty pages. A subsequent sync may succeed even though the failed writeback never reached storage.
A failed sync of a live WAL, image, or authoritative metadata record fences its table for writes, barriers and feed-slot advancement until RECOVER TABLE or a writer restart. This includes a failure syncing a directory to make one of those files durable. Reads can continue where the table still has a coherent state.
An unpublished temporary file can be discarded and written again to a fresh file. If a users-file replacement was visible when publication failed, the next users change first writes a fresh copy of the in-memory record.
If a conditional or transaction commit marker becomes visible before its directory sync fails, the operation reports an unknown outcome and leaves the marker for recovery.
If the decision was already durable when an intent cleanup or a live-data checkpoint sync failed, the operation still reports the committed result. The failure fences subsequent writes. A sync needed only to publish or remove a derived count file stops that checkpoint and leaves its WAL in place for a retry.

A failed sync during FLUSH WAL reports `OUTCOME_UNKNOWN stage=barrier_sync` with the affected table.
The server finishes the other tables' barriers before returning. A failure before the sync can be retried while the table is healthy.

A failure during tombstone compaction publication fences the table until RECOVER TABLE or a writer restart. The server publishes the fence and releases DDL and feature metadata admission before logging the cause.

### Syncs outside an open table

| Context | Failure and recovery |
| --- | --- |
| Users file | An unpublished replacement can be retried with a fresh file. A visible replacement with an unconfirmed directory sync reports `OUTCOME_UNKNOWN stage=users_record`. The registry keeps the visible users state and writes it to a fresh file before another users change can succeed. A sync failure opening the registry refuses startup. |
| Named migration and feature activation records | A failed private preparation can be discarded. After a decision becomes visible, a sync failure fences the catalog until writer restart, which checks and completes any retained decision. Named migrations can then be retried by the same name and text. |
| Data directory manifest | A sync failure during first publication refuses startup. A failed version-floor update stops DROP before it moves the table. A later attempt writes a fresh manifest and only a successful publication advances the in-memory floor. Feature activation follows the catalog fence above. |
| Backup and restore staging | A failed sync aborts the copy or its publication. A fresh attempt writes fresh output files, and a copy that still has its incomplete guard is treated as interrupted. A failed destination sync leaves the source tables' admission unchanged. |
| Table directory publication | CREATE and RESTORE TABLE attempt to retire a failed publication and fence the name if they cannot. An unconfirmed name-floor replacement fences that table before SWAP or RENAME moves it. A failed sync after DROP moves a table reserves the name until recovery. A failed sync after a swap or rename fences the affected names. Recovery of a guarded swap writes a fresh copy of any retained decision before continuing. |
| Slot records and version clock | Startup initialization and recovery refuse table opening on a sync failure. A failure in a private restored copy aborts that copy. SWAP uses a fence for each closed participant while writing its slot marks. A live slot record or clock publication uses its open table's fence. A failed offline clock rebuild returns an error to the operator. |
| Recovery and rollback | Failed startup repairs refuse writer opening. An already fenced table can still repair a rejected WAL tail or publish a fresh snapshot close record where read-only replay is coherent. Those operations leave the durability fence in force. |

Malformed WAL headers and interior frames are refused; only crash-shaped incomplete tails are repaired during writer recovery.

Keep `chunkdb.version` and `.chunkdb.initialized` with every table's artifacts.
With both records missing, a writer refuses chunk artifacts or a startup inventory that is capped or unavailable. Offline verification reports an error in the same cases.
Writer startup leaves revision and recovery records unchanged. Restore a consistent backup, [rebuild the clock](REBUILD_VERSION_CLOCK.md) offline with `chunkdb_admin rebuild-version-clock`, or reinitialize the whole store.
Resolve any inventory access or traversal error before running the rebuild. The tool needs to inspect the stored revisions before it can set a new clock.
A missing or malformed clock beside a valid initialized marker, or a malformed marker, is also refused and has the same remedies.
Read-only inspection remains available and reports an unknown completed revision as null.

## Catalog revision

With `catalog_revision`, the catalog revision record is synced before a catalog statement changes anything and again before its revision is published to WATCH CATALOG.
A crash between the two moves the next start to a new revision, so a published revision never names two catalog states; see [catalog revision](design/CATALOG_REVISION.md).
A failed catalog revision write leaves the record to be written anew before it can cover another change or publish a revision.
A filesystem rollback or a cold copy of the data directory keeps the catalog epoch, so a consumer must not resume against it with AFTER.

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

WATCH REPLICATION delivers commits at the live completed frontier, with the same durability as the producing operation.
Collection and compaction pushes follow publication of their coordinate-index decisions and have separate live revisions for resuming with AFTER.
If a published maintenance decision cannot be assigned a replication entry, replication history requires a resync. The durable decision and the ordinary feed and slot frontier keep their existing guarantees.
Replication history is in memory. When the requested position has left the live ring or predates capture, the watch sends `resync` and the mirror must be rebuilt from a copy.
Durable slot delivery applies to ordinary watches. Each server provides its own durability guarantees. APPLY acknowledges a commit after making it durable on the follower.

## Platforms and scope

- Linux uses fdatasync where applicable, with fsync fallback and directory fsync.
- macOS requests F_FULLFSYNC and falls back to fsync for unsupported operations.
- Windows requires FlushFileBuffers, native file IDs for scoped live-artifact syncs, and the directory-sync capability used by publication and snapshot bookkeeping.
- Required atomic publication or sync failures return errors, including required Windows bookkeeping in relaxed mode.
- On Linux and macOS, SWAP TABLES requires an atomic directory exchange and syncs `tables/` before acknowledging success.
- On Windows, SWAP TABLES requires the exclusive writer lock. It syncs a guard record before moving either table, syncs the completed moves, then removes the record and syncs its removal before acknowledging success.

On Windows, a crash before guard publication leaves both names as they were. A guard that survives a crash tells the next writer to finish the swap by table identity before it opens any tables.
An error before publication or a failed first move whose guard was durably removed leaves the tables under their old names. A failure that leaves the outcome unresolved fences both names. RECOVER TABLE on either name finishes a retained guard and opens that name. Restarting opens both.
Read-only and multi-process starts refuse a pending guard, and `chunkdb_verify` reports it as recovery pending or damaged.

`chunkdb_verify` inspects files without modifying them. A writer start performs recovery.
See [Storage format](STORAGE_FORMAT.md), [Backup and restore](BACKUP.md), and [Limitations](KNOWN_LIMITATIONS.md).
Implementation details are in [Persistence design](design/PERSISTENCE.md).
