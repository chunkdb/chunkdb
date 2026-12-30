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

- BACKUP TO: `tables`, `files`, `bytes`, and `cuts`, in that order. The first three fields are counts. Each entry of `cuts` contains `table`, `epoch`, and `revision`. SKIP DAMAGED appends `skipped`, with one entry per omitted chunk containing `table`, `chunk` coordinates, damaged `file`, `code`, and `detail`. On a [replication group](replication-group.md) member the last field is `replication`, a map with `group_id`, `member_id`, `term`, and `index`: the last log entry that the backup holds.
- BACKUP STREAM: the complete backup over the connection. See [backup stream framing](../../protocol/backup-stream.md#backup-stream).
- RESTORE TABLE: the new `table`, its `epoch`, its `parent_epoch` and `fork_revision` (the backed-up epoch and cut), and the `files` and `bytes` copied. A restore that ALLOW SPLIT let through adds the transaction IDs as `split_transactions`.

## Notes

A multi-table backup captures each table's revision at one common cut. Ordinary writes can resume before the files are copied. It includes users and rights, so protect it as sensitive data.

DROP TABLE, ALTER TABLE ... RENAME TO, SWAP TABLES, MIGRATE, RECOVER TABLE, PROMOTE TABLE and WAL archive passes can wait while a backup captures the source. Copying and stream delivery run outside that wait.

For a table with `shared_durability_log`, a backup copies the native WAL of the cut. Restoring a directory backup preserves the feature, and restoring a stream produces a table that uses native WAL. A [WAL archive restore](archive-restore.md) preserves it too.

RESTORE TABLE never replaces a table. Use SWAP TABLES from [Table names](../tables/table-names.md) to put the restored table under the live name.

CANCEL, KILL CONNECTION or a statement timeout stops RESTORE TABLE only before it publishes the table, and nothing is restored. While it copies, SHOW CONNECTIONS shows its `progress`: `files_done` of `files_total` and `bytes_done` of `bytes_total`. After the copy it stays at the totals while the table is checked and published. `progress` is null while the restore checks the backup before the copy, and once the statement completes.

### Back up a replication group

Every member with synchronous writes runs both backup forms: the leader, a follower and a member without a quorum. The backup holds what this member has applied, the same log entry for every table. Every later leader keeps these entries. A write acknowledged after the cut, or one that this member has not applied yet, is not in the backup. Compare `term` and `index` with `SHOW REPLICATION GROUP` on the leader to see how old the copy is.

Prefer a follower. While files are linked, a write to a chunk with a full checkpoint backlog and the collection of empty chunks can wait. On the leader that can delay other writes.

The copy is an ordinary backup. It has the users, rights and request IDs of the cut and no membership, so restore makes a standalone server. The group and the log entry stay recorded in the restored directory as its origin. A stream has no `replication` field, but its files record the same origin.

To make a new group of a backup, restore it on one server and start that server with [`--replication-create`](replication-group.md#create-a-group). The new group has another ID. The [guide](../../backup/replication-group.md) has the steps after the loss of all members or of a majority.

A change of a table or a member that installs the leader's directory can delay the start of a backup. Once the files are linked, an installation goes on beside the copy, and the backup keeps its own cut.

## Limits

Both backup forms require BACKUP or MANAGES USERS, a writable server and a session outside a transaction. BACKUP TO also requires a configured backup directory. RESTORE TABLE requires MANAGES USERS, ADMIN on `*`, or both BACKUP and ADMIN on the new name. One backup runs at a time.

BACKUP STREAM uses a private copy in the data directory and stays the one running backup until its transfer ends. After preparing the copy it releases the statement worker, so other clients can use it. SHOW CONNECTIONS reports the files and file bytes sent. CANCEL and the statement timeout can stop it before the terminal frame is admitted. KILL CONNECTION and disconnection also stop the transfer. An interrupted reply closes the connection.

See [Backup and restore](../../BACKUP.md) for the steps and space requirements.

[Server reference index](../SERVER.md)
