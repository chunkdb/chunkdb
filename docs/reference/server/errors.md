# Errors

| Error | When | What to do |
| --- | --- | --- |
| BUSY | Another backup is running. | Wait for it to finish. |
| DISK_FULL | A backup or restore copy or a backup staging-file replacement runs out of filesystem space. | Check the server error log for the path and free space before retrying. Remove an incomplete backup destination before using its name again. |
| INTERNAL | RELOAD TLS cannot load the certificate and key. | Fix the files. The previous certificate stays in use. |
| INTERNAL | Required persistence or copying fails, a backed-up chunk is damaged, a restore source is incomplete, damaged or changed, or the server stops a restore before publication. | Check the error and [Durability](../../DURABILITY_CONTRACT.md). For a damaged chunk, see [Repair damaged chunks](../../BACKUP.md#repair-damaged-chunks). |
| INVALID_ARGUMENT | Backup configuration, destination or source is invalid, the backup has no such table, or its features or stored options differ from what this server serves. | Follow [Backup and restore](../../BACKUP.md). |
| INVALID_ARGUMENT | RELOAD TLS runs on a server without a `chunks://` listener. | Start a TLS listener first. |
| INVALID_ARGUMENT | RESTORE TABLE names a missing backup. | Check the backup name relative to `--backup-dir`. |
| INVALID_ARGUMENT `reason=split_transactions` | RESTORE TABLE would restore one table's part of transactions that also changed other tables of the backup. | Restore the whole backup, or add ALLOW SPLIT. |
| INVALID_ARGUMENT | You run FLUSH WAL, BACKUP or RESTORE TABLE on a server started with `--read-only`. | Run it on a server started without `--read-only`. |
| OUTCOME_UNKNOWN stage=publication_guard_reinstatement | BACKUP TO could not confirm the destination's publication state. | Inspect and verify the destination before retrying. |
| PERMISSION_DENIED | FLUSH WAL requires a WRITE grant or higher. SHOW METRICS requires MONITOR or ADMIN on `*`. RELOAD TLS requires ADMIN on `*`. Both backup forms require BACKUP or MANAGES USERS. RESTORE TABLE requires MANAGES USERS, ADMIN on `*`, or both BACKUP and ADMIN on the destination name. | Check `right` and `table`, then request access. |
| TABLE_EXISTS | RESTORE TABLE names a table that exists. | Restore under another name with AS. |

PERMISSION_DENIED includes the required `right` and its `table` scope. See [protocol errors](../../protocol/errors.md#errors-and-uris) and [connection-closing replies](../../protocol/connection-closing-replies.md#connection-closing-replies).

[Server reference index](../SERVER.md)
