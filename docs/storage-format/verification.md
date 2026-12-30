# Checkpoint and verification boundaries

A checkpoint publishes a complete image through atomic temporary-file replacement before removing or archiving its WAL.
Synced modes, retained history, or the established durability floor require file/directory syncs.
A fresh relaxed store before its first barrier can omit them. Replay validates/skips frames already represented by the image.
Empty-chunk collection records the empty state when needed, removes the image before the live WAL, and retains the durable revision floor.

Explicit present-zero blocks are not collected.
Temporary files use `<target>.tmp.<pid>.<thread>.<clock>.<sequence>` names; writer recovery cleans recognized unpublished artifacts, while read-only opening and verification do not modify them.
`chunkdb_verify --data-dir <path>` checks a catalog or standalone store without repairing it, including its manifest, claimed INACTIVE owner root, bookkeeping and chunk artifacts.
It checks the owner scopes of a `commit_groups` catalog and its tables before replaying chunks.
It checks the transaction slot together with the [retained request IDs](request-ids.md): every record, their order and the last record the slot names. Damage yields `transaction_group_invalid`, and a decision a writer still has to settle yields `transaction_group_pending`. A member of a replication group publishes the request IDs before the slot that names their end. A stop in between yields the warning `transaction_requests_pending`, and the next start finishes it.
A damaged `chunkdb.position` yields `table_position_invalid`.
For `chunkdb.replication.pending`, it checks the decision's checksum, directory identity, owning feature bit, agreement with any published membership, and the sealed genesis cut. A valid decision and matching cut yield `replication_recovery_pending`. Invalid evidence yields `replication_pending_invalid`. A directory that [asked to join a group or was admitted to one](replication-genesis.md#a-directory-that-joins) yields `replication_join_pending`, also before it has a manifest. A joined member without its first copy yields `replication_copy_pending`. The next start goes on in both cases. So does a member after an interrupted installation, which sets the feature bits of the directory before those of its tables. A bit that a table lacks is the error `feature_owner_missing` instead if a finished entry of the log enabled it, or if another table has it and no unfinished entry enables it. Once the log no longer has the entry and no table has the bit, the two cases look alike and yield the warning.
For a quiescent marked standalone table, it checks the [shared durability log](shared-durability-log.md) and replays the merged native WAL and redo view in memory without repairing either file.
After an interrupted writer session it checks each archived feed WAL alone and warns `feed_archive_history_unchecked`, since only writer recovery settles their order with the live WALs.
For a member of a replication group, it checks the [directory log](replication-log.md), the inventory and the [applied position](replication-membership.md#applied-position-and-change-marker). It decodes every retained entry, follows the members from one election record to the next, and compares the change marker with the entry it names. Committed entries that the tables miss or a marker above the applied position yield `replication_apply_pending`. If no entry after the applied position changes users, `chunkdb.users` must have the digest that the log names. The directory manifest must have every feature that a retained and applied entry enabled. Failure to verify the log or its associated records yields `replication_log_invalid`. During a guarded switch it checks the guard and both sides of the pending moves and reports `replication_install_pending` or `replication_install_invalid`. Complete recovery before checking the resulting directory as a whole.
A directory with a [replication origin](data-directory-manifest.md) yields the information `replication_origin` with the group ID, term and index it was copied from.
Its exit status is 0 without warnings/errors, 1 with warnings/errors, and 2 for invalid arguments or an unreadable target.

Findings carry stable codes and relative paths.
See [durability](../DURABILITY_CONTRACT.md) for acknowledgement, FLUSH, filesystem sync, and recovery guarantees.
