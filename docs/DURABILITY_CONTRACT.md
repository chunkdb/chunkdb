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
| PROMOTE TABLE | The applied cut, new primary role and new epoch are durable together under the existing table name. |

A checkpoint that publishes a changed coordinate-index count syncs its image and directory even in relaxed mode, then syncs the replacement count file before removing or archiving the WAL. Recovery derives the live count from committed chunk state. A failure specific to publishing or removing the derived count file leaves the WAL in place and the table serving. A later checkpoint retries the publication or collects the empty chunk.

Conditional SET CHUNK makes its rollback boundary durable before attempting the change. In relaxed mode its new data can still be lost. A message shares its publishing write or transaction's durability. A checkpoint can discard message history once the WAL is no longer needed. Slot delivery stays within the durable frontier, and saved ACKs govern retention. CHANNEL filters are persisted with the slot and apply to live delivery and replay. Filtered commits still count toward retention. Slot progress can advance through processed revisions while a later commit waits for durability, after any earlier merged CHUNKS frame is sent.

An IF EPOCH mismatch on CREATE SLOT or DROP SLOT returns INVALID_ARGUMENT before slot publication or removal. A connection loss before the CREATE SLOT reply leaves its outcome unconfirmed. SHOW SLOTS identifies the table epoch and slot name, with no receipt for the specific creation request.

Outside a transaction, a changing `SET CHUNK ... BLOCKS` publishes one chunk revision and one WAL frame for the complete edit list.
Without IF it has the ordinary write guarantees in the table above. With IF it uses the same rollback boundary and decision as `SET CHUNK ... META`.
The new frame can still be lost in relaxed mode, in which case recovery loses all the edits in that frame together.
In synced modes the frame is synced before success. Inside a transaction the edits become durable together at COMMIT.

In a [protocol pipeline](PROTOCOL.md), each executed statement follows its own durability rules. A reply from a statement that entered its irreversible decision can share a transport write with earlier replies. The server finishes sending it before starting another statement on that connection. Losing the connection before receiving the reply can leave the write outcome unknown.

A [write tag](PROTOCOL.md#write-tags) is covered by the WAL frame's header checksum and has the durability of the write or COMMIT it accompanies.
For a transaction, the first frame carries the tag and the transaction intent governs recovery of every frame. Recovery keeps the tag with the commit or removes it with the rolled-back frames.
Durable slots replay tags from their retained live and archived WALs across restart. Chunk images omit tags, and a backup preserves tags only in the WAL frames included in its state cut.

## Transaction inputs and writes

A transaction may read several tables and write one. COMMIT validates recorded reads from other tables under shared chunk locks held through publication of the write table. DESCRIBE's snapshot revision adds no chunk read dependency. A validation conflict occurs before the writer publishes the intent covering its changed chunks.

The writer prepares rebased block edits under the chunk locks before publishing the rollback intent and installs the prepared edits after publishing the committed intent. COMMIT uses synced transaction intents. The commit-group owner remains INACTIVE and startup replay refuses GROUP frames. See [Commit group storage](STORAGE_FORMAT.md#commit-group-owner).

COMMIT makes its own writes durable. Earlier relaxed writes that supplied inputs can still be lost. To preserve the inputs as well, coordinate with the input writers and run FLUSH WAL after their writes and before BEGIN, keeping the inputs stable until the snapshot is captured. Synced durability on the input tables also protects those writes.

COMMIT of a read-only transaction checks the snapshots it used. The writes it observed retain their original durability guarantees.

DROP TABLE, SWAP TABLES and RENAME TO wait for COMMIT's leases. If the catalog change wins admission first, a transaction that used the changed table conflicts at COMMIT. See [Transactions](TRANSACTIONS.md).

## Slot member handoffs

A member handoff fences new ACKs from the retiring generation and flushes its accepted ACKs through the durable frontier before granting any of its partitions to another watch. UNWATCH, ACK timeout and disconnect use the same forced record publication. The handoff receives the result of that publication before releasing the claim.
If the flush fails with accepted ACKs still unwritten, the group refuses new watches with that failure. An ambiguous slot record publication reports `OUTCOME_UNKNOWN stage=slot_records` and requires table recovery or a writer restart. A definite failure in the group can be cleared by restarting the writer.
If archive cleanup fails after the final ACK is confirmed, the retiring watch can report the cleanup error. A successor can still start from the saved position when the slot remains usable.
After restart, members join from the exact positions in the atomic slot record. An ACK that had yet to reach that record can replay its changes. Membership changes preserve each partition's position and resync flag except where a flushed ACK advances it.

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

## Replication and loss of a primary

Replication is asynchronous and per table. The primary replies without waiting for feed delivery or APPLY on any follower. A partition can interrupt replication while the primary continues to acknowledge writes.

| Successful operation on the primary | What survives on the primary's storage |
| --- | --- |
| Write in `relaxed` | A process crash can lose writes still in a WAL batch. Power loss can also lose written but unsynced changes. |
| Write in `fsync-wal` or `fsync-checkpoint` | The change survives process crash and power loss when the storage honors the required syncs. |
| COMMIT or FLUSH WAL | COMMIT makes its own writes durable. FLUSH WAL makes writes acknowledged before the barrier durable. These guarantees apply in every local mode. |

After primary loss, a promoted follower starts from its own applied cut. An acknowledged primary write that missed that cut can be absent from the new primary in every local mode, including after COMMIT or FLUSH WAL. A successful data APPLY is durable on the follower's storage in all modes. A progress-only APPLY advances the live position, which can move back after restart. Promotion records the actual cut, including any live progress at the time of promotion.

Chunkdb provides no synchronous replication mode, quorum write acknowledgement or automatic election. The operator must fence the former primary before promoting a follower. Promotion does not revoke the former primary's ability to take writes. See [Operate a follower table](REPLICATION.md).

The directory guard selects the follower's applied cut under a new epoch. A crash before guard publication leaves the follower. Recovery checks the complete successor against the guard's sealed inventory and verifies its storage records before moving either directory. If an artifact is missing or has changed, recovery refuses to proceed and preserves the follower. A refused first move can leave the follower in place if the writer confirms both original paths and durably withdraws the guard. An unconfirmed publication or a failure opening the durable successor fences the table and returns `OUTCOME_UNKNOWN stage=table_promotion`. RECOVER TABLE or a writer restart settles a recoverable decision before the table serves again.

## Writer ownership

The exclusive writer holds the operating system lock for the data directory and refreshes its heartbeat in `writer.meta`.
Writable access requires a filesystem whose operating system locks work across hosts. The exclusive lock conflicts with both exclusive and shared writers. Catalogs opened with the multiple-process option hold a shared lock and do not publish a heartbeat. The heartbeat provides diagnostics on filesystems with host-local locking.
Metadata naming another host refuses writer startup regardless of heartbeat age. A clean shutdown leaves the last record in place. To move the directory to another host, verify that the old writer has stopped before clearing `writer.meta`.
A new exclusive writer that acquires the OS lock may archive a local record whose process has exited before publishing its own. Windows checks process exit through a synchronization handle.
An error opening or reading writer metadata, including a record larger than 4096 bytes, refuses startup and preserves the record.
A watchdog reports a stale heartbeat at five seconds of age, including while a refresh is blocked. The writer keeps its operating system lock and continues serving requests.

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

A successful barrier protects its state through later checkpoints. Changing a table's durability mode flushes pending WAL batches before reopening it. Clean shutdown attempts barrier work on writable tables and logs failures. A barrier after restart cannot recover writes already lost in a crash. A successful slot TAKEOVER durably saves the previous watch's accepted ACK and closes its connection before replying.

On a fenced table, orderly close, including RECOVER TABLE, attempts to append pending relaxed batches whose WALs can still accept them. It leaves unresolved WALs to recovery. A successful FLUSH WAL reply confirms that the barrier completed.

Barrier time grows with the files and directories written without sync since the preceding barrier. The server uses up to 16 sync threads per table and schedules table barriers on the shared maintenance pool. Above 65,536 tracked entries a table syncs the affected large-chunk directories and their files. Above 65,536 such directories it syncs the entire table. On Windows, checkpoint publication and WAL rollback that need the publication lock wait for the barrier's syncs.

## WAL archive

With `--archive-dir` or `--archive-command`, checkpoints sync their images in every mode and keep WALs as sealed segments. The writer attempts an archive pass at startup, every `--archive-interval-ms`, and at clean shutdown. A pass samples a completed revision per table, syncs WALs, and checkpoints each chunk whose live WAL holds a change through that cut.

A published seal certifies that the sealed table's WAL through its recorded revision S is durable in segments listed by that record or earlier records in its chain.

A format-5 seal can certify a positive time bound B. The archive advances the table clock and checks for outstanding leases before sampling S. WAL frames above S have a commit time at or above B, including after a writer restart. The writer persists the time floor before staging the seal and checks it against the published chain and staged seals before reopening tables. A pass that finds an active lease can still seal the revision and report a zero time bound. Followers use zero because APPLY retains commit times from the primary.

Feed retention removes the originals only after the archiver has synced the staging links and their directory's parent, including after a failed sync on a previous pass.
The publisher checks each new segment's replay descriptor and required pinned image before retention may remove the feed files. A seal inventory cannot certify a staged segment whose replay base is missing or differs from its descriptor.

A busy, fenced or otherwise unsealed table carries its last published position if available. A pending catalog recovery decision prevents a new seal until writer restart. Writes beyond the newest certified position and changes a dropped table made after its last seal have no archive durability guarantee.

A failed shipment leaves staged files on the writer for a later pass. The writer durably stages the seal before shipping and advances the chain only after successful shipment. With `--archive-command`, a successful command acknowledges durable storage at the destination. Startup with archiving resumes interrupted shipment on the same chain. Startup without archiving ends the chain. See [WAL archive flags](SERVER_FLAGS.md#wal-archive).

The `wal_archive_bytes` statistic reports the archiver's latest complete observation of visible sealed WAL file lengths. The seal record determines the archived durability frontier. See [Table stats](reference/CHUNKS.md#table-stats).

## Backup and name changes

| Operation | Publication and recovery |
| --- | --- |
| Multi-table backup | One cut across the table data includes committed transactions whole. Later writes can proceed while pinned files are copied. |
| BACKUP TO | Success publishes synced data and a verified inventory. SKIP DAMAGED explicitly omits and records damaged chunks. |
| BACKUP STREAM | Uses the same cut and inventory rules. The receiver needs a validated container and the complete stream terminator. Durability of a locally saved file depends on the receiver syncing it and its parent directory. |
| Offline restore and RESTORE TABLE | Publish complete data with fresh table epochs after staging, including `chunkdb_restore --table`. An interrupted or unconfirmed publication requires checking the destination. A failed online restore can fence the new name. |
| SWAP TABLES | Flushes both tables before exchanging the names and persists the exchange before success. Linux and macOS require an atomic directory exchange. On Windows the writer syncs a swap guard before moving either table and startup finishes a surviving guard before serving. |
| ALTER TABLE ... RENAME TO | Flushes the table before durably moving it. After crash recovery it has one of the two names, with the grants on that name. |
| Offline quarantine | Syncs the saved files and record before removing the live WAL and then the image. After an interruption the chunk can be whole, without its WAL, or gone. Rerun quarantine before opening the writer. |
| DROP TABLE | Success durably removes the table and its exact grants. After crash recovery both remain or both are gone. |
| `chunkdb_restore --archive` with `--until-revision` or `--until-time` | The restored tables, new epochs and successor clocks are durable before the destination opens. Writer and read-only startup refuse a guarded destination. A sync error after guard removal preserves the installed generation and reports an unknown outcome. |

Restore persists a successor clock in the staged copy before exposing the new epoch. Restored chunks keep their stored revisions and commit times. The immediate parent and fork revision identify the backup cut. An ordinary table that takes a name through restore, swap or rename can report a higher chunk version to invalidate earlier conditional-write tokens. Feed revisions, SCAN CHUNKS SINCE positions and lineage keep their stored values. Followers keep the primary's revisions. A failed name change can still invalidate a token, so read it again before a conditional write.

Revision and time restore verify the backup, the seals' published coverage, the archive files and the chunk states at the replay boundaries. All chunks of a table transaction share one revision, so the inclusive cut keeps or omits them together. The offline tool installs the catalog manifest last and syncs the rebound files and destination names before removing the incomplete guard. It records an outstanding parent sync inside each newly created destination ancestor and completes that sync on retry. Writer startup and offline admin commands recheck the guard under the writer lock. Read-only startup checks it after reading the manifest. Before deleting an incomplete entry, a retry moves it into a private directory and rechecks its recorded native identity there. It can finish publication of an installed generation using the original backup marker and recorded identities after archive retention has pruned its seals. A sync failure after guard removal reports an unknown publication outcome and preserves that generation.

## Failures

A stalled BACKUP STREAM can hit its output deadline even after the terminator is queued. Offline restore validates a complete input before publishing. An online RESTORE TABLE whose source path is missing returns INVALID_ARGUMENT before staging a table.

An ordinary rejected write is unapplied unless the server reports OUTCOME_UNKNOWN. An unknown outcome means the durable result could not be confirmed. A visible conditional or transaction commit marker whose directory sync fails is left for recovery. Cleanup failure after a durable commit preserves the committed reply. If a required intent-cleanup or live-data checkpoint sync fails at that point, later writes are fenced.

A `CANCELLED applied=false reason=connection_killed` reply confirms that a queued or running statement stopped before its commit decision. When a connection closes without a complete reply after the decision, the client may have an unknown outcome. See [connection-closing replies](PROTOCOL.md#connection-closing-replies).

If a visible transaction commit record cannot be made durable, COMMIT reports an unknown outcome and fences the table before releasing its chunk locks.
Writers already waiting on any changed chunk are refused before they can append behind its rollback boundary.
When a conditional rollback intent may survive failed publication and cleanup, the chunk rejects waiting writers before releasing its lock.
A failed sync of an earlier WAL boundary fences the table and rejects the pending conditional write or COMMIT before it appends.
FLUSH WAL and slot passes wait for overlapping boundary syncs to finish before reporting success or publishing a frontier.
An APPLY retry against a fenced follower returns INTERNAL until recovery resolves the follower's state.

A required sync failure on a live WAL, image or authoritative table metadata, including a directory sync to publish it, fences that table for writes, barriers and slot advancement. A later successful sync alone cannot establish durability for data the failed writeback may have discarded. Coherent reads can remain available. Use [RECOVER TABLE](reference/TABLES.md#notes) or restart the writer, then determine the application outcome before retrying.

FLUSH WAL waits for submitted table barriers even if one fails. An unknown outcome takes precedence over a definite error. A failed sync gives `OUTCOME_UNKNOWN stage=barrier_sync` with the affected table. WAL repair failure can report `stage=wal_append_repair`. A pre-sync error can be retried while the table is healthy. SWAP stops before exchanging the names if either participant's barrier fails and identifies the table if the barrier outcome is unknown.

A failed sync of private staging can be retried with fresh files. A visible users-file replacement with uncertain durability reports `OUTCOME_UNKNOWN stage=users_record`. The next users change first persists the visible state in a fresh file. An unconfirmed migration or feature activation fences the catalog and requires writer restart. A named migration has one durable decision for all its steps and its completion record. A crash before the decision leaves the steps unapplied and the ledger unchanged. SHOW MIGRATIONS snapshots the caller's rights with the completed ledger and fails during pending recovery. After restart, retry the same name and text. It returns `skipped` if already recorded and keeps the original `applied` record.

Named migration decisions cover schema, slots, and grants on one table, or rights changes for one grant target. The server rejects data writes and steps naming different tables or grant targets before any migration decision.

CREATE TABLE and RESTORE TABLE try to withdraw a failed publication and fence the name if withdrawal fails. A failed sync of a backup destination leaves the source tables' admission unchanged. A backup with its incomplete guard is treated as interrupted.

Outside MIGRATE, DROP TABLE and RENAME TO journal grant changes before the directory move. Recovery applies the grants if the move happened and discards the journal if the table stayed in place. A failure to complete or discard that journal can fence the catalog until writer restart. An unconfirmed DROP move reserves the name. A failed name-floor sync fences the affected table before a SWAP or RENAME moves it. If compaction publication fails, the server fences the table until recovery and releases DDL and feature metadata admission before logging the failure.

Writer recovery can trim a crash-shaped incomplete WAL tail or roll back to a recorded boundary. Malformed headers and interior frames are refused. Recovery and offline feed replay validate canonical WAL names in conditional intents and every complete nonzero rollback prefix. They refuse conflicting cuts or aliased archives beyond a cut before touching WALs or replaying revisions. A zero cut syncs the existing WAL directory before removing its intent even when the WAL was already unlinked. For a conditional intent whose WAL directory is absent, recovery syncs its parent.

An unconfirmed promotion decision or move fences the affected name. Recovery of a guarded swap or promotion writes a fresh copy of any retained decision before continuing.

Keep `chunkdb.version` and `.chunkdb.initialized` with the table. A missing or invalid clock in an initialized table, an invalid initialized marker, or both records missing with chunk artifacts or an uncertain inventory refuses writer opening. Verification also reports missing clock records as an error when it finds chunk artifacts or cannot complete the inventory. Startup leaves the revision and recovery records unchanged. Restore a consistent backup or [rebuild the version clock offline](REBUILD_VERSION_CLOCK.md) after resolving any inventory access or traversal error. Read-only inspection reports an unknown completed revision as null.

With `catalog_revision`, the writer records an in-progress revision before a catalog change and persists the completed revision before publishing it to WATCH CATALOG. A crash with a surviving in-progress record advances the revision at startup. A failed revision record write must be repaired with a new write before the record can cover another change or publish a revision. Filesystem rollback and cold copies preserve the epoch, so reconnect without AFTER after either.

## Disk full

A block or chunk write rejected with `DISK_FULL reason=disk_full` is unapplied. A failed append is rolled back before that reply. Earlier synced-mode acknowledgements are durable. Earlier relaxed writes can stay in memory awaiting another flush or eviction and a crash can lose them. FLUSH WAL returns DISK_FULL while a pending batch cannot be appended for lack of space.

If writing or closing a COMMIT WAL frame runs out of space and rollback succeeds, COMMIT also returns DISK_FULL and applies nothing. If rollback fails, recovery removes the rejected transaction's records. An ordinary write whose failed append cannot be cut back can have an unknown outcome. Both repair failures fence further changes. A WAL hard-linked by a backup can need free space for a shortened replacement.

When a checkpoint image cannot be written, the existing image and WAL stay available. The server logs the failure. The write that triggered the checkpoint stays acknowledged under its mode and a later write or eviction can retry the checkpoint. The four-interval background checkpoint threshold triggers inline work or a wait. It gives no fixed limit on data at risk when checkpointing or storage fails.

If writing or closing a temporary eviction WAL stream runs out of space and rollback succeeds, the triggering request returns DISK_FULL and leaves the earlier writes in their batch.
When repair of an earlier WAL batch fails while preparing a conditional write or COMMIT, the current command returns INTERNAL and is unapplied.
A conditional write whose WAL append repair fails under a rollback intent also returns INTERNAL. Local repair or recovery removes its records.

When preparing or copying backup files fails with a filesystem no-space error, BACKUP TO leaves an incomplete destination and RESTORE TABLE leaves its new name unpublished.
Both report `DISK_FULL reason=disk_full`. A backup whose guard removal cannot be made durable or reversed reports an unknown publication outcome.

## Replication watch

WATCH REPLICATION delivers commits through the live completed frontier with the producing operation's durability. Collection and compaction pushes follow durable publication of their coordinate-index decisions and have separate live resume positions. If a published maintenance decision cannot produce a replication entry, replication history requires resync while the durable decision and ordinary feed and slot frontier keep their guarantees. Replication history is in memory and is lost on primary restart. A position outside retained capture requires a new baseline. Backup and WAL archive restore create a new epoch and cannot seed a follower in the original epoch. See [Replication watch](reference/FEED.md#watch-replication).

## Platform requirements

Linux uses fdatasync for files where supported and fsync as needed, including for directories. Backup output files and pinned WAL generations use fsync. macOS requests F_FULLFSYNC and falls back to fsync for unsupported operations. Windows requires FlushFileBuffers, native file IDs for scoped syncs and directory-sync support. Required publication and sync failures are reported even in relaxed mode where the operation requires them.

On Windows a crash before guard publication leaves both names as they were. Startup finishes a surviving guard by table identity. An unresolved swap can fence both names. RECOVER TABLE on either name can finish a pending swap and reopen that name. Recover the second name separately or restart the writer.

A read-only or multi-process start refuses a pending swap or promotion. Read-only startup also refuses admission if a guarded table move changed the publication generation while it opened the catalog. `chunkdb_verify` inspects the files without repairing them and reports a retained guard as recovery pending or damaged.
