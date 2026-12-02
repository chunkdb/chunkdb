# Disk full

A block or chunk write rejected with `DISK_FULL reason=disk_full` is unapplied. A failed append is rolled back before that reply. Earlier synced-mode acknowledgements are durable. Earlier relaxed writes can stay in memory awaiting another flush or eviction and a crash can lose them. FLUSH WAL returns DISK_FULL while a pending batch cannot be appended for lack of space.

If writing or closing a COMMIT WAL frame runs out of space and rollback succeeds, COMMIT also returns DISK_FULL and applies nothing. If rollback fails, recovery removes the rejected transaction's records. An ordinary write whose failed append cannot be cut back can have an unknown outcome. Both repair failures fence further changes. A WAL hard-linked by a backup can need free space for a shortened replacement.

When a checkpoint image cannot be written, the existing image and WAL stay available. The server logs the failure. The write that triggered the checkpoint stays acknowledged under its mode and a later write or eviction can retry the checkpoint. At the four-interval or four-WAL-threshold backlog bound, an ordinary relaxed write waits for an active checkpoint that owns the chunk's files. It returns `BUSY reason=checkpoint_backlog` before applying the mutation if the backlog is still at the bound and the next checkpoint has yet to take ownership. The bound gives no fixed limit on data at risk when checkpointing or storage fails.

If writing or closing a temporary eviction WAL stream runs out of space and rollback succeeds, the triggering request returns DISK_FULL and leaves the earlier writes in their batch.
When repair of an earlier WAL batch fails while preparing a conditional write or COMMIT, the current command returns INTERNAL and is unapplied.
A conditional write whose WAL append repair fails under a rollback intent also returns INTERNAL. Local repair or recovery removes its records.

When preparing or copying backup files fails with a filesystem no-space error, BACKUP TO leaves an incomplete destination and RESTORE TABLE leaves its new name unpublished.
Both report `DISK_FULL reason=disk_full`. A backup whose guard removal cannot be made durable or reversed reports an unknown publication outcome.
