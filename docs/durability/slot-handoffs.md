# Slot member handoffs

## Durable slot frontier

Every slot emits changes only through a completed prefix whose durability the table worker has verified and whose frontier it has persisted. On a native `fsync-wal` writer table, the worker waits 5 ms after a periodic frontier pass before the next pass is due. After the first pass, native writes through the sampled cut have already flushed their WAL batches. The worker syncs any tracked unsynced artifacts and waits for overlapping WAL boundary syncs before certifying the cut. It releases the WAL-boundary and checkpoint publication locks before persisting the frontier and then signals the watches. The default ACK and retention checks on these tables run at a separate 100 ms interval.

Other tables default to a 100 ms frontier interval. An explicit `--slot-sync-ms` applies to all tables and schedules the full frontier pass directly at the requested interval. A worker restart on the same open table keeps its pending frontier deadline. Storage work, ACK and retention work on the same worker, and scheduling can extend the time between publications.

With the shared durability log, `fsync-wal` keeps the 100 ms default. After the first pass, the default periodic worker can skip locking every resident chunk because completed writes have already flushed their native WAL batches. It still syncs the tracked native WAL files and directories and waits for overlapping WAL boundary syncs before persisting the frontier.

A member of a [replication group](../reference/feed/slot-delivery.md#in-a-replication-group) with synchronous writes needs no sync for its frontier. The log on a majority has every change that the member has applied, so the frontier is the applied revision. The [positions](../design/SYNCHRONOUS_WRITES.md#slots) go through the log too, and the retry window and the forced record publication below do not apply.

## Periodic ACKs

The table worker keeps pending ACKs and its next check deadline across worker restarts. A definite failure of a periodic slot record write before replacement starts a one-second retry window and defers retention loss for the affected slots. Further failures and worker restarts leave that deadline in effect. The first worker pass at or after the deadline fences the store and preserves history for recovery if it cannot resolve the deferred ACKs. Archived files remain protected by the saved positions. If the replacement is visible but its durability is uncertain, the table fences writes immediately.

## Member handoffs

A member handoff fences new ACKs from the retiring generation and flushes its accepted ACKs through the durable frontier before granting any of its partitions to another watch. UNWATCH, ACK timeout and disconnect use the same forced record publication. The handoff receives the result of that publication before releasing the claim.
If the flush fails with accepted ACKs still unwritten, the group refuses new watches with that failure. An ambiguous slot record publication reports `OUTCOME_UNKNOWN stage=slot_records` and requires table recovery or a writer restart. A definite failure in the group can be cleared by restarting the writer.
If archive cleanup fails after the final ACK is confirmed, the retiring watch can report the cleanup error. A successor can still start from the saved position when the slot remains usable.
After restart, members join from the exact positions in the atomic slot record. An ACK that had yet to reach that record can replay its changes. Membership changes preserve each partition's position and resync flag except where a flushed ACK advances it.

An IF EPOCH mismatch on CREATE SLOT or DROP SLOT returns INVALID_ARGUMENT before slot publication or removal. A connection loss before the CREATE SLOT reply leaves its outcome unconfirmed. SHOW SLOTS identifies the table epoch and slot name, with no receipt for the specific creation request.

Slot delivery stays within the durable frontier, and saved ACKs govern retention. CHANNEL filters are persisted with the slot and apply to live delivery and replay. Filtered commits still count toward retention. Slot progress can advance through processed revisions while a later commit waits for durability, after any earlier merged CHUNKS frame is sent.
The shared archive replay window exists only in memory. After a restart, each watch resumes from its own saved positions or its accepted AFTER position.
