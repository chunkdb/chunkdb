# Errors

| Error | When | What to do |
| --- | --- | --- |
| BUSY | Another backup is running. | Wait for it to finish. |
| BUSY `reason=reply_budget` | The memory reserve for replies is occupied. | Retry after other replies finish. |
| CANCELLED or TIMEOUT, with `applied=false` | CANCEL or the statement timeout stopped the statement before its decision. | Run it again. |
| DISK_FULL `reason=disk_full` | A backup or restore copy, or a backup staging file, runs out of file system space. | Check the server error log for the path and free space before retrying. Remove an incomplete backup destination before using its name again. |
| DISK_FULL `reason=min_free_disk` | RESTORE TABLE finds less free space than `--min-free-disk-bytes`. The error gives `available` and `limit`. | Free space on the data file system. |
| INTERNAL | Required persistence or copying fails, a backed-up chunk is damaged, or server shutdown stops a restore before publication. | Check the server log and [Durability](../../DURABILITY_CONTRACT.md). For a damaged chunk, see [Repair damaged chunks](../../backup/damaged-chunks.md). |
| INTERNAL | A table is fenced when FLUSH WAL or a backup needs it. | Run [RECOVER TABLE](../tables/recovery.md) or restart the writer. |
| INVALID_ARGUMENT | The backup configuration, destination or source is invalid, the named backup is missing, the backup has no such table, or its features or stored options differ from what this server serves. | Follow [Backup and restore](../../BACKUP.md). |
| INVALID_ARGUMENT | RELOAD TLS cannot load the certificate and key. | Fix the files. The previous certificate stays in use. |
| INVALID_ARGUMENT | RELOAD TLS runs on a server without a `chunks://` listener. | Start a TLS listener first. |
| INVALID_ARGUMENT | You run FLUSH WAL, BACKUP or RESTORE TABLE on a server started with `--read-only`. | Run it on a server started without `--read-only`. |
| INVALID_ARGUMENT `reason=backup_invalid` | RESTORE TABLE finds the backup incomplete, damaged, changed or of an unsupported version. Nothing was restored. | Check the server log and run `chunkdb_verify` on the backup, then use another backup. |
| INVALID_ARGUMENT `reason=backup_stream_pipeline` | Another request was already sent behind BACKUP STREAM. The connection closes. | Wait for the complete stream before the next request. |
| INVALID_ARGUMENT `reason=feature_disabled` | RESTORE TABLE needs the feature named by `feature`: `table_lineage` on the backed-up table, or `secondary_indexes` in this directory. | [Enable the feature](../tables/feature-activation.md). For `table_lineage`, take another backup afterwards. |
| INVALID_ARGUMENT `reason=feature_disabled` | A replication group member cannot back up a table without `table_lineage`, because no restore would accept it. No backup was made. | Run `ENABLE FEATURE 'table_lineage'` on the leader and take the backup again. |
| INVALID_ARGUMENT `reason=replication_fenced` | BACKUP runs on a replication group member that failed to apply its log, or that has no synchronous writes. | Restart the failed member, or back up another member with synchronous writes. |
| INVALID_ARGUMENT `reason=split_transactions` | RESTORE TABLE would restore one table's part of transactions that also changed other tables of the backup. | Restore the whole backup, or add ALLOW SPLIT. |
| OUT_OF_RANGE `reason=response_limit` | The SHOW CONNECTIONS listing is larger than 1048576 bytes. | List with a user that sees fewer connections. |
| OUTCOME_UNKNOWN `stage=barrier_sync` | A FLUSH WAL sync failed. The error names the `table`. | Recover that table. See [Make earlier writes durable](../../durability/flush-wal.md). |
| OUTCOME_UNKNOWN `stage=publication_guard_reinstatement` | BACKUP TO could not confirm the destination's publication state. | Inspect and verify the destination before retrying. |
| PERMISSION_DENIED | You lack the right in [Users and rights](../../USERS.md#rights). The error includes the required `right` and its `table` scope. | Request access. |
| TABLE_EXISTS | RESTORE TABLE names a table that exists. | Restore under another name with AS. |

Membership statements have their own [error reasons](../../protocol/replication-group.md#membership-writes). See also [protocol errors](../../protocol/errors.md#errors-and-uris) and [connection-closing replies](../../protocol/connection-closing-replies.md#connection-closing-replies).

[Server reference index](../SERVER.md)
