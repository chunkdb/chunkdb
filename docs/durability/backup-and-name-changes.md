# Backup and name changes

| Operation | Publication and recovery |
| --- | --- |
| Multi-table backup | One cut across the table data includes committed transactions whole. Later writes can proceed while pinned files are copied. |
| BACKUP TO | Success publishes synced data and a verified inventory. SKIP DAMAGED explicitly omits and records damaged chunks. |
| BACKUP STREAM | Uses the same cut and represents shared durability tables as native WAL. The receiver needs a validated container and the complete stream terminator. Durability of a locally saved file depends on the receiver syncing it and its parent directory. |
| Offline restore and RESTORE TABLE | Publish complete data with fresh table epochs after staging, including `chunkdb_restore --table`. An interrupted or unconfirmed publication requires checking the destination. A failed online restore can fence the new name. |
| SWAP TABLES | Flushes both tables before exchanging the names and persists the exchange before success. Linux and macOS require an atomic directory exchange. On Windows the writer syncs a swap guard before moving either table and startup finishes a surviving guard before serving. |
| ALTER TABLE ... RENAME TO | Flushes the table before durably moving it. After crash recovery it has one of the two names, with the grants on that name. |
| Offline quarantine | Syncs the saved files and record before removing the live WAL and then the image. After an interruption the chunk can be whole, without its WAL, or gone. Rerun quarantine before opening the writer. |
| DROP TABLE | Before closing an unfenced table, the writer drains pending WAL batches. A failed drain stops the drop and keeps the original store and its pending writes. Success durably removes the table and its exact grants. After crash recovery both remain or both are gone. |
| `chunkdb_restore --archive` with `--until-revision` or `--until-time` | The restored tables, new epochs and successor clocks are durable before the destination opens. Writer and read-only startup refuse a guarded destination. A sync error after guard removal preserves the installed generation and reports an unknown outcome. |

Backup releases catalog metadata admission after capturing the source files and metadata. Bulk copying, stream delivery and staging cleanup run outside that admission.

Restore persists a successor clock in the staged copy before exposing the new epoch. Restored chunks keep their stored revisions and commit times. The immediate parent and fork revision identify the backup cut. An area restore that discards chunk state records that restriction in the synced fork revision entry before publishing the table. Consumers from the parent epoch must rebuild. An ordinary table that takes a name through restore, swap or rename can report a higher chunk version to invalidate earlier conditional-write tokens. Feed revisions, SCAN CHUNKS SINCE positions and lineage keep their stored values. Followers keep the primary's revisions. A failed name change can still invalidate a token, so read it again before a conditional write.

Revision and time restore verify the backup, the seals' published coverage, the archive files and the chunk states at the replay boundaries. All chunks of a table transaction share one revision, so the inclusive cut keeps or omits them together. The offline tool installs the catalog manifest last and syncs the rebound files and destination names before removing the incomplete guard. It records an outstanding parent sync inside each newly created destination ancestor and completes that sync on retry. Writer startup and offline admin commands recheck the guard under the writer lock. Read-only startup checks it after reading the manifest. Before deleting an incomplete entry, a retry moves it into a private directory and rechecks its recorded native identity there. It can finish publication of an installed generation using the original backup marker and recorded identities after archive retention has pruned its seals. A sync failure after guard removal reports an unknown publication outcome and preserves that generation.

BACKUP STREAM retains the private copy until transfer finishes or aborts. A stalled BACKUP STREAM can hit its output deadline even after the terminator is queued. Offline restore validates a complete input before publishing. An online RESTORE TABLE whose source path is missing returns INVALID_ARGUMENT before staging a table.

CREATE TABLE and RESTORE TABLE try to withdraw a failed publication and fence the name if withdrawal fails. A failed sync of a backup destination leaves the source tables' admission unchanged. A backup with its incomplete guard is treated as interrupted.

Outside MIGRATE, DROP TABLE and RENAME TO journal grant changes before the directory move. Recovery applies the grants if the move happened and discards the journal if the table stayed in place. A failure to complete or discard that journal can fence the catalog until writer restart. An unconfirmed DROP move reserves the name. A failed name-floor sync fences the affected table before a SWAP or RENAME moves it. If compaction publication fails, the server fences the table until recovery and releases DDL and feature metadata admission before logging the failure.

Catalog replay keeps the receiver’s grants attached to their local names during APPLY CATALOG drops and renames.
