# Durability contract

Durability means an acknowledged change survives a process crash or power loss on the writer's storage. The filesystem and device must honor the required sync and atomic publication operations. Keep a verified [backup](BACKUP.md) for storage loss or damage.

## What success means

A write-ahead log (WAL) holds changes for recovery. A checkpoint saves a chunk image. In the synced modes, the server syncs the image and its directory entry before removing the WAL it replaces.

| Operation | After a successful reply |
| --- | --- |
| Write in `relaxed` | The change is applied in memory. A process crash can lose changes still in a WAL batch. Power loss can also lose written but unsynced changes. |
| Write in `fsync-wal` | The WAL and required directory entries are synced before success. |
| Write in `fsync-checkpoint` | The same acknowledgement and checkpoint durability as `fsync-wal`. |
| Transaction COMMIT | All changed chunks of its one table commit together, durably, in every mode. Separate writes have separate outcomes. |
| Follower APPLY | A data push commits its chunks durably in every mode. A progress-only push advances the live position and can be lost on restart. |
| FLUSH WAL | Earlier acknowledged writes across the tables are durable in every mode. Concurrent writes acknowledged after the barrier begins may need another barrier. |

Conditional SET CHUNK makes its rollback boundary durable before attempting the change. In relaxed mode its new data can still be lost. A message shares its publishing write or transaction's durability. A checkpoint can discard message history once the WAL is no longer needed. Slot delivery stays within the durable frontier, and saved ACKs govern how long history is retained.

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

A successful barrier protects its state through later checkpoints. Changing a table's durability mode flushes pending WAL batches before reopening it. Clean shutdown attempts barrier work on writable tables and logs failures. A barrier after restart cannot recover writes already lost in a crash.

Barrier time grows with the files and directories written without sync since the preceding barrier. The server uses up to 16 sync threads per table and schedules table barriers on the shared maintenance pool. Above 65,536 tracked entries a table syncs the affected large-chunk directories and their files. Above 65,536 such directories it syncs the entire table. On Windows, checkpoint publication and WAL rollback that need the publication lock wait for the barrier's syncs.

## WAL archive

With `--archive-dir` or `--archive-command`, checkpoints sync their images in every mode and keep WALs as sealed segments. The writer attempts an archive pass at startup, every `--archive-interval-ms`, and at clean shutdown. A pass samples a completed revision per table, syncs WALs, and checkpoints each chunk whose live WAL holds a change through that cut.

A published seal certifies that the sealed table's WAL through its recorded revision is durable in segments listed by that record or earlier records in its chain. The time bound applies to later revisions whose commit time was taken after their revision. An in-flight conditional or expression write can have taken its time before its revision, and follower tables report a zero time bound because APPLY supplies primary commit times.

A busy, fenced or otherwise unsealed table carries its last published position if available. A pending catalog recovery decision prevents a new seal until writer restart. Writes beyond the newest certified position and changes a dropped table made after its last seal have no archive durability guarantee.

A failed shipment leaves staged files on the writer for a later pass. The writer durably stages the seal before shipping and advances the chain only after successful shipment. With `--archive-command`, a successful command acknowledges durable storage at the destination. Startup with archiving resumes interrupted shipment on the same chain. Startup without archiving ends the chain. See [WAL archive flags](SERVER_FLAGS.md#wal-archive).

## Backup and name changes

| Operation | Publication and recovery |
| --- | --- |
| BACKUP TO | Success publishes a synced, verified inventory and data at a completed cut per table. Table cuts can differ. SKIP DAMAGED explicitly omits and records damaged chunks. |
| BACKUP STREAM | Uses the same cut and inventory rules. The receiver needs a validated container and the complete stream terminator. Durability of a locally saved file depends on the receiver syncing it and its parent directory. |
| Offline restore and RESTORE TABLE | Publish complete data with fresh table epochs after staging. An interrupted or unconfirmed publication requires checking the destination. A failed online restore can fence the new name. |
| SWAP TABLES | Flushes both tables before exchanging the names and persists the exchange before success. Linux and macOS require an atomic directory exchange. On Windows the writer syncs a swap guard before moving either table and startup finishes a surviving guard before serving. |
| ALTER TABLE ... RENAME TO | Flushes the table before durably moving it. A crash leaves one table name. Exact grants can remain on both names after an interrupted rename. |
| Offline quarantine | Syncs the saved files and record before removing the live WAL and then the image. After an interruption, rerun quarantine before opening the writer. |

Restore persists a successor clock in the staged copy before exposing the new epoch. Restored chunks keep their stored revisions and commit times. The immediate parent and fork revision identify the backup cut. An ordinary table that takes a name through restore, swap or rename can report a higher chunk version to invalidate earlier conditional-write tokens. Feed revisions, SCAN CHUNKS SINCE positions and lineage keep their stored values. Followers keep the primary's revisions. A failed name change can still invalidate a token, so read it again before a conditional write.

## Failures

An ordinary rejected write is unapplied unless the server reports OUTCOME_UNKNOWN. An unknown outcome means the durable result could not be confirmed. A visible conditional or transaction commit marker whose directory sync fails is left for recovery. Cleanup failure after a durable commit preserves the committed reply.

A required sync failure on a live table artifact fences that table for writes, barriers and slot advancement. A later successful sync alone cannot establish durability for data the failed writeback may have discarded. Coherent reads can remain available. Use [RECOVER TABLE](reference/TABLES.md#notes) or restart the writer, then determine the application outcome before retrying.

FLUSH WAL waits for submitted table barriers even if one fails. An unknown outcome takes precedence over a definite error. A failed sync gives `OUTCOME_UNKNOWN stage=barrier_sync` with the affected table. WAL repair failure can report `stage=wal_append_repair`. SWAP stops before exchanging the names if either participant's barrier fails.

A failed sync of private staging can be retried with fresh files. A visible users-file replacement with uncertain durability reports `OUTCOME_UNKNOWN stage=users_record`. The next users change first persists the visible state in a fresh file. An unconfirmed migration or feature activation fences the catalog and requires writer restart. Retry a recovered migration with the same name and text.

CREATE TABLE and RESTORE TABLE try to withdraw a failed publication. If withdrawal fails, the server fences the name. An unconfirmed DROP directory move also reserves the name until recovery. Backup destination failures leave the source tables' admission unchanged.

Writer recovery can trim a crash-shaped incomplete WAL tail or roll back to a recorded boundary. Malformed headers and interior frames are refused. Keep `chunkdb.version` and `.chunkdb.initialized` with the table. A missing or invalid clock in an initialized table, an invalid initialized marker, or both records missing with chunk artifacts or an uncertain inventory refuses writer opening. Restore a consistent backup or [rebuild the version clock offline](REBUILD_VERSION_CLOCK.md). Read-only inspection reports an unknown completed revision as null.

With `catalog_revision`, the writer records an in-progress revision before a catalog change and persists the completed revision before publishing it to WATCH CATALOG. A crash with a surviving in-progress record advances the revision at startup. Filesystem rollback and cold copies preserve the epoch, so reconnect without AFTER after either.

## Disk full

A block or chunk write rejected with `DISK_FULL reason=disk_full` is unapplied. A failed append is rolled back before that reply. Earlier synced-mode acknowledgements are durable. Earlier relaxed writes can stay in memory awaiting another flush or eviction and a crash can lose them. FLUSH WAL returns DISK_FULL while a pending batch cannot be appended for lack of space.

If writing or closing a COMMIT WAL frame runs out of space and rollback succeeds, COMMIT also returns DISK_FULL and applies nothing. If rollback fails, recovery removes the rejected transaction's records. An ordinary write whose failed append cannot be cut back can have an unknown outcome. Both repair failures fence further changes. A WAL hard-linked by a backup can need free space for a shortened replacement.

When a checkpoint image cannot be written, the existing image and WAL stay available. The server logs the failure. The write that triggered the checkpoint stays acknowledged under its mode and a later write or eviction can retry the checkpoint. The four-interval background checkpoint threshold triggers inline work or a wait. It gives no fixed limit on data at risk when checkpointing or storage fails.

## Platform requirements

Linux uses fdatasync for files where supported and fsync as needed, including for directories. macOS requests F_FULLFSYNC and falls back to fsync for unsupported operations. Windows requires FlushFileBuffers, native file IDs for scoped syncs and directory-sync support. Required publication and sync failures are reported even in relaxed mode where the operation requires them.

On Windows an unresolved swap can fence both names. RECOVER TABLE on either name can finish a pending swap and reopen that name. Recover the second name separately or restart the writer. A read-only or multi-process start refuses a pending swap. `chunkdb_verify` inspects the files without repairing them.

See [Operations](OPERATIONS.md), [Storage format](STORAGE_FORMAT.md) and [Compatibility](COMPATIBILITY.md). Follower APPLY is a single-table operation and provides no cross-machine durability guarantee.
