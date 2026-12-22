# Online backup and restore

```text
BACKUP TO 'destination' [SKIP DAMAGED]
BACKUP STREAM
RESTORE TABLE table FROM 'backup' [AS name] [ALLOW SPLIT]
```

## Arguments

- `destination`: an absent or empty relative directory under the configured backup directory. Use `/` separators. Rooted paths, backslashes, `..` components, and symlinks below the resolved backup directory are refused.
- `backup`: a completed backup under the configured backup directory, with the same path rules.
- `table`: a table the backup holds. `name`: the new table, `table` when AS is omitted.
- `SKIP DAMAGED`: leave out each chunk whose image or WAL fails the `chunkdb_verify` checks instead of refusing the backup.
- `ALLOW SPLIT`: restore the table even when it holds only part of a [cross-table transaction](../../backup/one-table.md#split-transactions).

## Returns

- BACKUP TO: `tables`, `files`, `bytes`, and `cuts`, in that order. The first three fields are counts. Each entry of `cuts` contains `table`, `epoch`, and `revision`. SKIP DAMAGED appends `skipped`, with one entry per omitted chunk containing `table`, `chunk` coordinates, damaged `file`, `code`, and `detail`.
- BACKUP STREAM: the complete backup over the connection. See [backup stream framing](../../protocol/backup-stream.md#backup-stream).
- RESTORE TABLE: the new `table`, its `epoch`, its `parent_epoch` and `fork_revision` (the backed-up epoch and cut), and the `files` and `bytes` copied. A restore that ALLOW SPLIT let through adds the transaction IDs as `split_transactions`.

## Notes

A multi-table backup captures each table's revision at one common cut. Ordinary writes can resume before the files are copied. It includes users and rights, so protect it as sensitive data.

DROP TABLE, ALTER TABLE ... RENAME TO, SWAP TABLES, MIGRATE, RECOVER TABLE, PROMOTE TABLE and WAL archive passes can wait while a backup captures the source. Copying and stream delivery run outside that wait.

For a table with `shared_durability_log`, a backup copies the native WAL of the cut. Restoring a directory backup preserves the feature, and restoring a stream produces a table that uses native WAL. RESTORE TABLE of a marked table requires WAL archiving off. No [WAL archive restore](archive-restore.md) accepts a backup that contains one.

RESTORE TABLE never replaces a table. Use SWAP TABLES from [Table names](../tables/table-names.md) to put the restored table under the live name.

CANCEL, KILL CONNECTION or a statement timeout stops RESTORE TABLE only before it publishes the table, and nothing is restored. While it copies, SHOW CONNECTIONS shows its `progress`: `files_done` of `files_total` and `bytes_done` of `bytes_total`. After the copy it stays at the totals while the table is checked and published. `progress` is null while the restore checks the backup before the copy, and once the statement completes.

## Limits

Both backup forms require BACKUP or MANAGES USERS, a writable server and a session outside a transaction. BACKUP TO also requires a configured backup directory. RESTORE TABLE requires MANAGES USERS, ADMIN on `*`, or both BACKUP and ADMIN on the new name. One backup runs at a time.

BACKUP STREAM uses a private copy in the data directory and stays the one running backup until its transfer ends. After preparing the copy it releases the statement worker, so other clients can use it. SHOW CONNECTIONS reports the files and file bytes sent. CANCEL and the statement timeout can stop it before the terminal frame is admitted. KILL CONNECTION and disconnection also stop the transfer. An interrupted reply closes the connection.

See [Backup and restore](../../BACKUP.md) for the steps and space requirements.

[Server reference index](../SERVER.md)
