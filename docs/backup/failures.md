# If a backup or restore fails

## BACKUP TO and BACKUP STREAM

- `BUSY`: wait for the running backup to finish.
- `--backup-dir` is not set: set it before starting the server to use BACKUP TO or RESTORE TABLE.
- Unsafe or nonempty destination: choose an absent or empty path under the backup directory.
- Backup directory not owned by the server user or root, or writable by group or others: the error names it. Remove group and other write access, for example `chmod 755`, or choose another path.
- Incomplete backup: remove that failed destination before retrying. It cannot be restored.
- A damaged chunk: see [Repair damaged chunks](damaged-chunks.md).
- A fenced table: run RECOVER TABLE before taking another backup.
- Unfinished migration recovery: restart the writer before taking another backup.
- `OUTCOME_UNKNOWN stage=publication_guard_reinstatement`: publication may have happened. Verify the destination before deciding whether to use it.

Stopping the server aborts an unfinished backup. BACKUP TO continues after a client disconnect.

## RESTORE TABLE

- `TABLE_EXISTS`: restore under another name with AS.
- `INVALID_ARGUMENT` naming a missing backup: check its name relative to `--backup-dir`.
- `INVALID_ARGUMENT` naming features or options: restore offline with `chunkdb_restore`, or enable the feature on this server first.
- `INVALID_ARGUMENT reason=backup_invalid`: the backup is incomplete, damaged or of an unsupported version. The server log names the cause. Check the backup with `chunkdb_verify` and use another one.
- `INVALID_ARGUMENT reason=split_transactions`: restore the whole backup, or add `ALLOW SPLIT`.
- A failure after publication can leave the new name fenced if the server could not undo it. Check DESCRIBE and [RECOVER TABLE](../reference/tables/recovery.md) before retrying.

## chunkdb_restore

It exits with 0 on success, 1 on a failure, 2 for invalid arguments and 3 when publication may have happened. After 3, check the destination with `chunkdb_verify`.

- `--area` naming split revisions: choose an area that holds every chunk of those commits, or add `--allow-split`.
- `--table` naming split transactions: restore the whole backup, or add `--allow-split`.
- `backup has no WAL archive chain anchor` with `--archive`: the backup is older than the first seal, or it is from a member of a replication group. Take a new backup after a seal, or restore without `--archive`.
- `--check` with a full temporary directory: set `TMPDIR` to a directory with space for the whole unpacked stream.
- A stopped stream restore: run it again with the same destination. The tool reports and removes abandoned inputs in `.chunkdb.backup-input.*` after checking their ownership. A running restore keeps its input.
- A reported copy it cannot verify, or one in `.chunkdb.restore.*`: stop all restores and inspect the path. Remove only a copy you have identified as abandoned.

## Disk space

`DISK_FULL reason=disk_full` means a file system ran out of space. BACKUP TO uses the data file system for staging and the destination file system for the copy. RESTORE TABLE writes to the data file system. The server logs the path of the failed copy at error level. RESTORE TABLE also returns `DISK_FULL reason=min_free_disk` before copying when free space is below [`--min-free-disk-bytes`](../SERVER_FLAGS.md).

[Back up and restore data](../BACKUP.md)
