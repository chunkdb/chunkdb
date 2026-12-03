# Checkpoint and verification boundaries

A checkpoint publishes a complete image through atomic temporary-file replacement before removing or archiving its WAL.
Synced modes, retained history, or the established durability floor require file/directory syncs.
A fresh relaxed store before its first barrier can omit them. Replay validates/skips frames already represented by the image.
Empty-chunk collection records the empty state when needed, removes the image before the live WAL, and retains the durable revision floor.

Explicit present-zero blocks are not collected.
Temporary files use `<target>.tmp.<pid>.<thread>.<clock>.<sequence>` names; writer recovery cleans recognized unpublished artifacts, while read-only opening and verification do not modify them.
`chunkdb_verify --data-dir <path>` checks a catalog or standalone store without repairing it, including its manifest, claimed INACTIVE owner root, bookkeeping and chunk artifacts.
It checks the owner scopes of a `commit_groups` catalog and its tables before replaying chunks.
For `chunkdb.replication.pending`, it checks the decision's checksum, directory identity, owning feature bit, and agreement with any published membership. A valid decision yields `replication_recovery_pending`. An invalid decision yields `replication_pending_invalid`.
For a quiescent marked standalone table, it checks the [shared durability log](shared-durability-log.md) and replays the merged native WAL and redo view in memory without repairing either file.
Its exit status is 0 without warnings/errors, 1 with warnings/errors, and 2 for invalid arguments or an unreadable target.

Findings carry stable codes and relative paths.
See [durability](../DURABILITY_CONTRACT.md) for acknowledgement, FLUSH, filesystem sync, and recovery guarantees.
