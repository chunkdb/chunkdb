# Online backup and restore

## Arguments

- `destination`: an absent or empty relative directory under the configured backup directory.
- Use `/` separators; rooted paths, backslashes, `..` components, and symlinks below the resolved backup directory are refused.
- `backup`: a completed backup under the configured backup directory, with the same path rules.
- `table`: a table the backup holds; `name`: the new table, `table` when AS is omitted.
- `SKIP DAMAGED`: leave out each chunk whose image or WAL fails the `chunkdb_verify` checks instead of refusing the backup.

## Returns

- BACKUP TO returns `tables`, `files`, `bytes`, and `cuts`, in that order. The first three fields are counts. Each entry of `cuts` contains `table`, `epoch`, and `revision`. SKIP DAMAGED appends `skipped`, with one entry per omitted chunk containing `table`, `chunk` coordinates, damaged `file`, `code`, and `detail`.
- BACKUP STREAM sends the complete backup over the connection. See [backup stream framing](../../protocol/backup-stream.md#backup-stream).
- RESTORE TABLE: the new `table`, its `epoch`, its `parent_epoch` and `fork_revision` (the backed-up epoch and cut), and the `files` and `bytes` copied.

## Notes

A multi-table backup captures each table's revision at one common cut. Ordinary writes can resume before the files are copied.

For a table with `shared_durability_log`, BACKUP TO and BACKUP STREAM wait for the cut's writers, then pin, copy and sync the native files. BACKUP TO installs an empty log segment and settled record, which certify the cut for read-only inspection. Restoring a directory backup preserves the feature and binds the cut to the restored epoch. RESTORE TABLE requires a single-process destination with archiving off for marked tables. All WAL archive restore modes reject backups containing a marked table before claiming a fresh destination. BACKUP STREAM uses the same file inventory as native WAL tables, so current Go clients and the CLI can save it. Restoring that stream produces a table that uses native WAL. [Shared durability log](../../storage-format/shared-durability-log.md)

DROP TABLE, ALTER TABLE ... RENAME TO, SWAP TABLES, MIGRATE, RECOVER TABLE, PROMOTE TABLE, and WAL archive catalog capture can wait for backup to finish capturing the source. Bulk file copying and stream delivery run outside backup metadata admission on every platform.
It includes users and rights, so protect it as sensitive data.
RESTORE TABLE never replaces a table; use SWAP TABLES from [Tables](../tables/table-names.md) to put the restored table under the live name.
A table alone can be one part of [cross-table transactions](../transactions/transaction-statements.md) in the backup. RESTORE TABLE then returns `INVALID_ARGUMENT reason=split_transactions` with their IDs. ALLOW SPLIT restores the table anyway and adds the IDs as `split_transactions` to the reply. See [Split transactions](../../BACKUP.md#split-transactions).
CANCEL, KILL CONNECTION or a statement timeout stops RESTORE TABLE only before it publishes the table, and nothing is restored.
While RESTORE TABLE copies the backup, SHOW CONNECTIONS shows its `progress`: `files_done` of `files_total` and `bytes_done` of `bytes_total` copied; after the copy it stays at the totals while the table is checked and published.
`progress` is null while the restore checks the backup before the copy and once the statement completes, also after a failure.

When both revision bookkeeping records are missing, a writer refuses directories with chunk artifacts, a capped startup inventory, or an unavailable inventory.
Restore a consistent backup or reinitialize the whole store; a refused writer does not publish replacement revision records.
Read-only inspection remains available with an unknown completed revision; see [Durability](../../durability/failures.md#failures).

## Limits

Both backup forms require BACKUP or MANAGES USERS, the single-process writer lock and a session outside a transaction. BACKUP TO also requires a configured backup directory.
BACKUP STREAM uses a private copy in the data directory and keeps the backup guard until transfer ends. After preparing the copy, it releases the statement worker so other clients can use it while the transfer runs. It reports files and file bytes sent in SHOW CONNECTIONS. CANCEL and statement timeout can stop it before the terminal frame is admitted. KILL CONNECTION and disconnection can also stop the transfer. Each buffer gets a socket write deadline when it is ready to send. An interrupted reply closes the connection.
See [Backup and restore](../../BACKUP.md) for space requirements.

[Server reference index](../SERVER.md)
