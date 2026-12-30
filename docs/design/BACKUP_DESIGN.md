# Online backup

The server implements this design for BACKUP TO, BACKUP STREAM and offline restore.

`BACKUP TO 'snapshot'` creates a backup on the server's file system under the resolved `--backup-dir`.
The destination is absent or empty and outside the live source; absolute paths, `..` and symlinks below the resolved backup root are refused.
Root aliases, data paths, staging paths and verify/restore inputs may use symlinked ancestors.
`SKIP DAMAGED` leaves out each chunk whose image or WAL fails its checks and lists it in the reply as `skipped`. Without it a damaged chunk fails the backup.
BACKUP or MANAGES USERS is required; auth none uses the same bounded destination policy.
Only a single-process read-write catalog supports backup, since another process could change files outside these holds.
One backup owns a nonblocking catalog-wide backup guard; another receives BUSY.
The reply contains per-table epoch/revision cuts and table/file/byte counts.
CANCEL, KILL CONNECTION, the statement timeout and server shutdown stop a backup before it publishes. BACKUP TO continues after a client disconnect.
Ordinary failure leaves an incomplete marker; uncertain durable publication has an explicit unknown-outcome error.

## Cut and pin

Each table has a backup pin acquired while open.
Exclusive table operations wait for it before publishing Busy and before taking catalog operations_mutex.
A separate metadata gate serializes capture against named migrations: MIGRATE holds its shared side through decision publication and completion, and backup holds its exclusive side through table/schema capture and the catalog, users and migration-ledger snapshot.
A backup started during a healthy migration waits for that operation to finish, then captures its completed metadata.
After acquiring the gate, backup rechecks catalog health and refuses a pending migration journal; it never copies an unfinished decision.
If a migration fails after its durable decision while backup waits, the catalog is fenced and the waiting backup fails with a recovery-required error, retaining its incomplete target guard without a complete marker or copied table contents.
New backup requests against the fenced catalog fail admission; restarting a single-process writer completes the validated journal before backup can proceed.
A mutex/CV maintenance gate excludes maintenance replacement, collection and archive moves while linking a table's file set; checkpoints take its shared side without waiting under chunk locks and defer if it is held.
Releasing a holder and requesting shutdown directly notify cancellable waits; no timed locks or periodic cancellation acquisition loops are used.
Pinning never loads regular chunks, so it cannot trigger inline eviction or recursively enter maintenance.

Backup prepares its destination and staging before taking feature admission for the cut. It reads the staging directory's source identity under a short initial hold. For a multi-table inventory, it reacquires feature admission exclusively, then reacquires backup metadata admission and refreshes the inventory. It verifies the source identity and reads the admitted owner under that hold.
With the inventory stable, backup acquires the table pins and maintenance holds for every table. It then pauses table admission and drains existing leases in epoch order.
Once all admissions are paused, it samples each table's next revision minus one. This gives one data cut before any admission resumes.
The pauses release before WAL flushing and file linking. Backup freezes the root manifest and releases feature admission before linking, and each table releases its pin and maintenance hold after linking its own files. Transactions acquire cohorts through table admission, so DDL queued on backup metadata or a backup pin leaves unrelated transactions free to commit. DDL can proceed on a released table subject to backup metadata admission.
Cross-table commits keep every table lease until the decision has retired and all native WALs and in-memory changes are published. Draining leases excludes any pending group from the cut. An unsettled decision fences the affected stores.

The store owns the feed's stable per-thread Producer registry even without subscriptions.
Before reserving a version, a write stores its lower bound on its own aligned producer; the bound remains through postcommit durability work and is cleared at scope completion.
Clock loads, bound publication and version reservation use the watermark's sequentially consistent Dekker pairing.
For a single table, backup samples S = next revision minus one, then checks the clock and producer bounds for writes in flight through S. A multi-table backup samples its revisions after the leases drain.
The backup sleeps on the registry's completion condition variable until the cut completes or CANCEL or shutdown requests stop.
A writer clearing its bound checks the waiter count. If it sees a waiter, it takes the completion mutex and notifies the waiters.
Feed End clears its capture buffers and detaches its registry reference; ended subscriptions cannot later clear another feed's buffers.
The store keeps producer nodes alive through feed recreation and until its own close.

Pin enumerates names without reading cold images or replaying their WALs.
It coordinates admission/eviction with each large-chunk registry and retains ordinary chunk locks while flushing resident batches and recording file lengths.
Cold image/WAL files are hard-linked directly, without adding regular chunks to the cache.
Maintenance prevents checkpoint replacement; destructive WAL repair or rollback uses inode replacement when a staging hard link exists, preserving the captured bytes.
No frame above S is admitted into the completed cut, including chunks loaded or written while pinning.
Durability poison, failed snapshot generation and resident WAL repair failure abort.
All mutations load and lock their targets before reserving revisions; transactions lock every target before their one revision.
The cut includes either all changes from a cross-table transaction or none. A restored directory gets its own transaction counter.

Record frozen table manifests with schema history, a clock ceiling above S, initialized markers and an even snapshot generation for the independent copy.
Capture the fixed-size empty coordinate inventory as metadata under the table pin. This leaves the copy reader and staging cleanup with no file shared with an empty table during a concurrent DROP. Populated inventories and their index files stay hard-linked.
Slot metadata keeps names and loss state, clamping positions to S; archives are excluded because restore resets consumption to S.
Release each table's pin and maintenance hold after capturing its links and metadata.
Then save catalog metadata, the durable users file and the completed migrations ledger outside those table holds, while still holding the metadata gate.
Release the metadata gate before copying the pinned files, so subsequent migrations may proceed without changing the captured metadata.
Read staged image/WAL bounds and fully validate replay outside writer and maintenance locks.
A WAL whose accepted frames all lie through S can retain its whole captured crash-consistent bytes; otherwise select the final accepted frame end through S.
Hard links retain old inodes after normal checkpoint/GC resumes.
On Windows, copy readers open the staged hard-link names with delete sharing. Source handles used to capture a table close under its capture hold.

## Members of a replication group

A member's tables change through its log, and a writer keeps its lease until its entry is applied. A pause of table admission could then wait for an entry that has no quorum. A member therefore takes its cut between two applied entries, as for the [copy of a directory](SYNCHRONOUS_WRITES.md#copying-the-directory). It needs no leader, no quorum and no log entry.

1. Prepare the destination and the staging directory. Wait until no other capture runs on this member, then until no change of a table runs.
2. Take the feature and metadata gates, read the table inventory and pin every table. Pause application. If a table changes, or the set of tables is another one by then, release everything and wait for that change.
3. Take the maintenance hold of each table. Sample its revision and its slots, and read the request IDs, the transaction counter, the users, the migration ledger and the root manifest. All of them belong to the same entry.
4. Resume application, then link and copy as on a standalone server.

| Event | Effect |
|---|---|
| The leadership changes before or after the cut | None. The cut is committed, and every later leader keeps it. |
| A table changes while the backup pins | The change goes first. The backup starts its capture again. |
| An entry fails to apply while the backup waits | The backup is refused with `replication_fenced`, since a table can have a part of the entry. |
| A directory installation starts during the capture | It waits until the files are linked. |
| A directory installation starts during the copy | It goes on. The staged links keep the old files. |

The statement holds the member's directory, which an installation needs alone, only until every file is linked. After that the backup reads its own staging and the record of the commit owner, which is the same on every member. It must not use a served table then.

Users come from the published registry, so a change that waits for its disk does not hold the cut. The slots come from memory too, because their file can have older positions. Every request ID that the member knows at the cut is in the backup, also one whose table was dropped: the log applied each ID with its write.

A copy with a membership could start as a second member of its group. The copied root manifest loses the membership, term and vote and names the group, the log position and the prefix digest as [origin](../storage-format/data-directory-manifest.md). Completion, verification and restore refuse a manifest that still has `quorum_failover`. A restored directory gets a new directory ID, so its genesis differs from that of the old group, and no old member accepts it as a peer.

A table without `table_lineage` cannot be restored, and a group from an older seed can lack the feature until `ENABLE FEATURE` adds it. The backup is refused before it links a file.

The copy for a member that is behind does not count as a running backup, and it does not remove the staging of one. A backup and such a copy can run at the same time, but only one of them captures. The other waits until the files of the first are linked. It holds up no table change while it waits, so `CREATE TABLE` still runs on the leader.

## Intents and publication

Rollback intents <=S must finish repair before their write bounds clear; failed repair poisons the store.
A retained committed intent has the same replay outcome as no intent; every transaction frame is included or excluded together.
Intents of later operations govern only excluded frames, so the derived cut needs no intent files.
Never copy writer locks, temporary table artifacts or foreign entries. A backup has no feed archives either. Only the [copy for a member that is behind](SYNCHRONOUS_WRITES.md#copying-the-directory) has them.
Copy in bounded blocks with stop checks, sync copied files and directories, then write the CRC-protected marker and inventory last.
The incomplete guard is durable before contents become visible, and its removal is the completion point.
Prepare reply allocations and final stop checks before that point.
If completion directory sync fails, reinstate and sync the guard; failed durable reinstatement yields an explicit unknown publication outcome.
A durable CRC-protected staging owner record binds each private directory name to its source data_dir_id.
Staging cleanup failure, after a completed copy or a failed backup, produces a warning and leaves private cleanup work for the next backup or writer start; it does not reject a completed copy.
Each backup, holding the backup guard before it stages files, and each single-process writer start remove recognized copies owned by that catalog, even under an aliased staging root.
`<data_dir_id>.<nonce>` names establish ownership before the guard is written.
Nonce-only names are not recognized.
The writer lock and backup guard exclude any other backup that could own a recognized copy; a writer start without the writer lock leaves staging in place.
Foreign, malformed or unprovably owned entries, and entries holding a backup marker or guard, are preserved and reported by verification.
A removal failure is a warning; it neither fails a backup nor refuses the start.
An abandoned target remains explicitly incomplete.
Server/store open refuses even a complete backup directory; verification checks marker, exact safe inventory, CRCs, metadata, cuts and ordinary storage without mutation.
True WAL damage fails; ordinary crash tails can be normalized by restore.
Verification also reports leftover `.chunkdb.backups` staging.

## Streaming

`BACKUP STREAM` shares the capture and copy phases with BACKUP TO.
It uses a private validated copy under the source-owned staging entry, releases the capture links before transfer, and keeps the backup guard until the transfer ends.
The statement worker reads and writes bounded blocks. The connection poller can signal peer input or close while capture waits, and cancellation wakes an output wait directly.
The stream file uses the same cuts and inventory, and its trailer digests the descriptors. Offline restore extracts and validates a private guarded backup before ordinary restore publication.

## Restore and crashes

Restore verifies the source and builds a sibling temporary directory under a durable restore guard.
It generates a fresh data_dir_id and a new epoch per table, normalizes ordinary crash-shaped WAL tails and rewrites validated image/WAL identity headers while preserving historical schema, compression, optional sections and feature flags.
The completed migrations ledger keeps its records and is re-encoded against the fresh data_dir_id; retrying the same named steps with unchanged text and required current rights skips them instead of changing the restored schema again.
Clocks stay above S; retained slots get the new epoch at S, a fresh baseline and no archives.
Old-epoch consumers receive resync, and repeated restores choose different identities.
After syncing the temporary tree, an exclusive atomic directory rename publishes the target; platforms without that primitive refuse publication.
Sync the parent and remove/sync the restore guard last, with the same explicit unknown-outcome rule.
Failed prepublication restore removes only its own temporary copy; a crashed sibling is named in the next restore error.
A crash before completion leaves an absent or guarded target; a complete source backup stays unchanged.
