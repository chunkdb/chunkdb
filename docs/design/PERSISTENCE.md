# Persistence design

Each table records its own durability mode in its manifest.
The guarantees require a filesystem and device that honor the requested sync and atomic publication operations.
They cover this data directory only. [Replication](FAILOVER.md) copies commits to other servers. Only a write in a group with [synchronous writes](SYNCHRONOUS_WRITES.md) waits for another server.

## Acknowledgements

| Operation / mode | Success guarantees |
|---|---|
| Ordinary writes, `relaxed` | Applied in memory; WAL frames may remain batched or unsynced, so power loss can lose acknowledged writes. |
| Ordinary writes, `fsync-wal` | The WAL frame, in the chunk's WAL or in the [shared durability log](WAL_FLUSH_SHARING.md), and required new directory entries are synced before acknowledgement; checkpoints are synced before they remove a WAL. |
| Ordinary writes, `fsync-checkpoint` | The same as `fsync-wal`; the code treats every mode other than `relaxed` alike. |
| `FLUSH WAL`, every mode | All writes acknowledged before the statement arrived are durable in every table. |
| Transaction COMMIT, every mode | Every changed chunk of every table in the transaction is committed together, durably, or none is committed. |

Every change of one chunk is one checked WAL frame, including full-size SET CHUNK; recovery applies a complete frame or none of it.
A transaction, an [area write or SET CHUNKS](../reference/chunks/area-writes.md) commits all its chunks together. Separate statements outside a transaction have no common boundary.
Changing a table's durability mode first flushes its pending batches; the new mode applies after ALTER replies.

## Checkpoints, deletion and barriers

A checkpoint writes a same-directory temporary image, closes it with error checking, and atomically replaces the image.
In synced modes the image and directory entry are synced before deleting the WAL it replaces.
Relaxed mode preserves this durability floor once a FLUSH WAL or a slot pass, including the first pass at CREATE SLOT, starts its syncs, once a transaction COMMIT or a conditional write makes its WAL boundary durable, and conservatively after reopening an initialized store.
Consequently a later checkpoint cannot discard an earlier barrier's durable state.

Empty-chunk collection persists an empty-state frame where needed, removes the image before the WAL, and syncs these steps when durability requires it.
Recovery therefore cannot resurrect deleted contents from an older image.
Present blocks whose values are zero are not empty blocks.

FLUSH WAL serializes concurrent barriers, flushes pending batches, and syncs tracked WALs, images and directories table by table.
It writes pending batches without a sync and syncs them with the other tracked files, from up to 16 threads.
Above 65,536 tracked entries, files are tracked by their large-chunk directory, and every file in it is synced.
Above 65,536 such directories, every file and directory of the table is synced.
The first explicit barrier on a reopened store does the same, because the list of files an earlier store left unsynced is lost in a process crash or a failed reopen. A complete handover from the previous store or a first slot pass replaces this sweep.
The barrier drains its tracked set and sets the durability floor under the checkpoint publication lock, then releases the lock before syncing, except on Windows.
A publication before the drain left its unsynced artifacts in the drained set.
A later one sees the floor and syncs its replacement before removing or replacing a WAL.
A conditional write or transaction that syncs its chunk's files itself leaves them in every drain until its syncs end.
Before acknowledging a barrier or persisting a slot frontier, the pass waits for active boundary syncs and checks the table fence.
Writes acknowledged after it started may require the next barrier.
A failed sync fences the table and reports an unknown barrier outcome. An error before the sync leaves the tracking set eligible for retry while the table is healthy.
File and directory path syncs identify the opened object by its native file ID, including through archive links. Each table tracks active syncs under a short mutex and waits for a device sync only when the native ID matches. The barrier still syncs independent files in parallel.
A clean shutdown attempts barrier work on writable tables and logs failure. It syncs what its own stores wrote and leaves a pending first sweep to the next open.
After a crash, a new process's barrier cannot recover acknowledged writes already lost by that crash.

## Commit decisions and failures

Conditional SET CHUNK (IF VERSION or IF ABSENT) commits by appending [one WAL frame](#conditional-chunk-writes).
Metadata and projected SET CHUNK always take this path; a whole-state SET CHUNK without a condition, a chunk's first write included, is an ordinary write.
A COMMIT that writes one table records all changed chunks' durable boundaries in a CKTI version 2 intent with state 0, appends and syncs one frame per changed chunk, then publishes the intent with state 1 before exposing the new states. A COMMIT that writes several tables uses the [directory decision](../storage-format/transaction-intents.md#cross-table-decisions).
Startup rolls back boundaries from CKTI in state 0 and retains WAL frames for CKTI in state 1. No statement writes the conditional intents CKRB and CKRC, but recovery also resolves them if it finds one. Conditional recovery validates the intent name and derives the WAL path from its chunk coordinates.
Cleanup failure after a durable commit is logged rather than reported as a rejected mutation.
If that failure is a sync error, the current acknowledgement stands and later writes are refused.

An ordinary data-mutation error means the mutation was not applied, except an explicit `OUTCOME_UNKNOWN stage=...` outcome.
A decision that became visible but could not be made durable has an unknown outcome and fences the store until RECOVER TABLE or a restart.
A failed local rollback also fences durability-changing operations until RECOVER TABLE or startup completes repair; its rejected mutation remains rejected.
Retry application work only after distinguishing these outcomes and completing required recovery.

Named migrations prepare all participating metadata before durably publishing a redo journal.
Journal publication commits the step; recovery completes its schema/users/slot changes and ledger record together.
Post-decision failures fence the catalog until writer restart, including a completion whose ledger exists but whose table failed to reopen.
Retry the same migration name and text after restart to obtain applied/skipped behavior.

## Fenced tables

A table is fenced while it is out of service or cannot accept changes:

- ALTER replaced its manifest but could not reopen it.
- A failed DROP could not reopen it, or could not tell whether its directory moved.
- A failed CREATE published its directory but could not remove it again.
- Its store is fail-closed after a durability failure.
- Its snapshot generation failed.
- Its feed cleanup failed.

Other tables keep serving; SHOW TABLES lists a fenced table and DESCRIBE reports its reason with the definition it served last.
RECOVER TABLE runs the part of writer startup that belongs to that table, with the same code.
It waits for backup metadata capture and pinning, then takes DROP's admission, so no statement runs on the table.
Before it closes the store as shutdown does, it refuses stored options that opening would refuse.
It removes the table's interrupted operation directories, drops an interrupted narrowing and opens the table, which runs its crash recovery.
Watches of the old table end with INTERNAL, and a new watch resumes on the recovered one.
A failed recovery leaves the table fenced and out of service.
A fenced catalog refuses RECOVER TABLE: completing a decided migration rewrites files that other tables and users share, so only a restart completes it.

## Read-only access

`chunkdb_server --read-only` and the library's read-only `ChunkStore` follow the coherence rules below. See [Read-only server](../server/read-only.md).
`chunkdb_verify` performs non-mutating file inspection.
Add `--features` to inspect registered names, manifest masks, ownership, and pending activation decisions.

Mapped snapshot generations bracket image/WAL/intent changes: odd before transition, a new even value after coherent completion.
A read-only chunk load accepts only one unchanged writer session and even mapped generation around its complete collection and applies pending rollback boundaries without modifying files.
Overlapping transitions share one odd epoch; the last active transition publishes the stable even generation before returning.
Read-only loads retry within a bounded budget and fail closed on malformed state, a persistent odd generation or exhaustion.
A checked crash fence stays odd for an open writer; OS writer ownership prevents readers from accepting cached even counters after a crash.
After a crash or failed generation, a writer must recover under a fresh session before reads resume.
Coherent shutdown publishes the durable fence even, including a retained validated rollback boundary; durability-poisoned write operations remain fenced.
Generation guards use lock-free mapped atomics without per-transition file sync, rename or mutex; data/WAL durability barriers are unchanged.
Completed publication never depends on an idle timer; unresolved or failed transitions still leave an odd generation.
This provides coherence per chunk, rather than a store-wide snapshot.

## Catalog, slots and backup

Manifests are synced and published without replacement before initializing directory/table contents.
CREATE and DROP use atomic directory publication/removal; success includes the required parent-directory syncs.
ALTER atomically publishes a checked manifest and schema history.

Slot activation quiesces writers and maintenance and durably establishes a checkpoint baseline before its initial position.
Slot passes sync completed producer state and persist a durable frontier; WATCH SLOT emits only through that frontier, including relaxed writes.
ACK positions are monotonic; [change feed](../reference/feed/watch-and-slot-statements.md#notes) describes persistence and acknowledgement batching.
Archives are released only using persisted positions; a sync failure fences the store.
A slot pass drains its tracked set and sets the FLUSH WAL durability floor under the checkpoint publication lock, then syncs it without the lock, except on Windows; a store's first pass also syncs every WAL and image under the lock; checkpoints and the writes waiting on them do not wait for its syncs.

Online backup pins each table's completed revision at the common cut and copies the checked inventory before publishing the synced completion record.
It captures schema, users and the completed migrations ledger under one metadata gate, waits for active migrations and refuses unfinished recovery, a fenced catalog or table.
Restore publishes a guarded new directory with fresh identities; an incomplete guard takes precedence over any completion record.
See [backup](../BACKUP.md) and [storage format](../storage-format/online-backup.md).

## Platform operations

Linux uses fdatasync where applicable with fsync fallback, and fsync for directories.
macOS requests F_FULLFSYNC for file and directory durability; unsupported-operation errors fall back to fsync.
Windows uses FlushFileBuffers/_commit and atomic handle-based rename; required directory-sync capability must be available or the operation fails.
These requests cannot compensate for storage that lies about persistence, damaged media or loss of required artifacts.

## Conditional chunk writes

The writer checks the condition under the chunk lock, makes the chunk's earlier acknowledged writes durable in every mode, then builds one frame with the complete new state. It prepares index entries and passes the statement's cancellation point first, so only the append and its sync can still refuse the write.
This is a group with one member: the frame's header and body checksums are its decision, so it needs no GROUP metadata, journal record or intent file.
This table gives the result of each failure.

| Failure | What the disk can hold | Result |
| --- | --- | --- |
| Before the append | Nothing | Memory is restored. |
| Failed or short append | A torn frame | The WAL is cut to its length before the append and the cut is synced, also in relaxed mode. The write is refused. |
| Failed sync (synced modes) | A whole frame that may not be durable | The table is fenced. The frame is cut and the cut is synced, then the write is refused. |
| The cut or its sync fails | A whole or torn frame may stay | The table is fenced and the outcome is unknown. |
| Crash during the append | A torn frame, or none | Recovery discards the torn frame. |
| Crash after the append, before the reply | A whole frame, possibly unsynced | Recovery keeps the frame if it survived. The client has no reply. |
| Crash after the reply | A durable frame in synced modes. In relaxed mode it can be unsynced. | A relaxed table can lose the write. |

An unanswered write can therefore survive a crash, as an ordinary write can.
A torn frame is discarded by the [live-WAL tail rules](../storage-format/wal-recovery.md), which refuse a tail that could hide a later acknowledged frame. No acknowledged frame can follow a torn conditional one, because the chunk lock is held until the append is resolved.
On a table with a shared durability log, recovery syncs an unanswered native frame before later redo can follow it. Activating that log on an existing table first syncs all its native files for the same reason.
Opening for writing syncs the intent directory after it resolves the files there, so an interrupted removal cannot bring a rollback boundary back after new writes.
