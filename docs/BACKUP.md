# Back up and restore data

Use BACKUP or MANAGES USERS to copy a running server. Set `--backup-dir` for BACKUP TO and online table restore. BACKUP STREAM needs no `--backup-dir`. The example uses the first administrator `admin` on a fresh server with default table settings. Counts and bytes depend on the files captured.

- [Create a backup](#1-create-the-backup), [download it](#download-a-backup), [verify and restore it](#2-verify-and-restore), or [serve it read-only](#3-inspect-a-backup)
- <a name="4-restore-one-table-into-a-running-server"></a><a name="5-restore-one-table-offline"></a><a name="split-transactions"></a>[Restore one table](backup/one-table.md), online or offline, whole or by area
- [Back up and restore a replication group](backup/replication-group.md), also after the loss of all its members
- <a name="restore-to-a-wal-archive-seal"></a><a name="incremental-backup-and-point-in-time-restore-by-revision"></a><a name="restore-an-incremental-backup-by-commit-time"></a>[Incremental backup and point-in-time restore](backup/point-in-time.md) with the WAL archive
- <a name="repair-damaged-chunks"></a>[Repair damaged chunks](backup/damaged-chunks.md)
- <a name="if-it-fails"></a>[If a backup or restore fails](backup/failures.md)

## 1. Create the backup

```cql docs-check
CREATE TABLE world (kind u8) CHUNK 2 x 2
SET BLOCK 0 0 IN world kind = 1
BACKUP TO 'snapshot'
```

```output
OK
1
tables = 1
files = 9
bytes = 1232
cuts:
  1) table = world, epoch = <epoch>, revision = 1
```

The destination is relative to `--backup-dir` and must be absent or empty, outside the live data directory. Use `/` separators. Rooted paths, backslashes, `..` components, and symbolic links or Windows reparse points below the resolved backup directory are refused. Missing parents are created with owner-only permissions.

On Linux and macOS, `--backup-dir` itself, every existing directory below it and an existing destination must belong to the server user or root and must not be writable by group or others. Such a directory is refused, not changed. Directories above `--backup-dir` are not checked. The configured backup and data directories themselves may use symbolic links, Windows directory junctions or extended-length (`\\?\`) paths.

The backup records a revision for each captured table. In a multi-table backup those revisions are one cut of the catalog's table data, with each committed transaction included whole. The server pauses table admission to capture them. Ordinary writes can continue while it links and copies the files. Tables created after capture are outside the backup.

### Download a backup

`BACKUP STREAM` sends the same cut over the connection. Save it with the CLI and restore it like a directory backup.

```sh
chunk-cli --uri "$CHUNKDB_URI" backup --stream snapshot.ckst
chunkdb_restore snapshot.ckst /var/lib/chunkdb/restored
```

Your own client must implement the [stream reply](protocol/backup-stream.md): write the nonempty payloads in order to a private file, validate the container and publish it only after the empty terminator. For tables using `shared_durability_log`, a stream stores native WAL and restores to native WAL. Use BACKUP TO to preserve shared durability.

The server needs room in its data directory for a private validated copy during transfer. `chunkdb_restore` unpacks the stream to a private sibling of the destination, so allow space for both the unpacked backup and the temporary restore copy. A cancelled transfer, or one that loses its connection, is incomplete and must be taken again. SHOW CONNECTIONS on another connection shows the files and bytes sent.

## 2. Verify and restore

Stop any server that uses the destination first. The destination must be absent or empty and must not overlap its source.

```sh
chunkdb_verify --data-dir /backups/snapshot
chunkdb_restore /backups/snapshot /var/lib/chunkdb/restored
chunkdb_server --data-dir /var/lib/chunkdb/restored
```

Verification checks inventory, checksums, table cuts and storage integrity without modifying the backup. If another process creates a file at the destination during restore, publication fails and the file stays in place. A server started without `--read-only` refuses a backup directory.

Restored tables receive new epochs, meaning new identities for feed consumers. Each table records its backed-up epoch and cut as its **lineage**. Committed chunk revisions, commit times and deletion floors are kept. Users keep their passwords and rights, and completed migrations keep their names, text and order. Results of writes with a [request ID](protocol/request-ids.md#durability-and-limits) stay known.

Saved slot names start at their restored table cuts, without previous history, so a slot's next watch without AFTER starts with resync. A consumer exactly at the parent cut can continue when the server can prove no changes are missing. Any other position, or a later crash or restart that removes that proof, gives a resync that carries the lineage. See [Restore and resume](compatibility/restore-and-resume.md).

If the data was copied from a member of a [replication group](backup/replication-group.md), `chunkdb_restore` prints `replication origin: copied from group=<id> term=<term> index=<index>` with the last log entry of that copy. The restored directory is a standalone one and keeps this origin, and so do its own later backups. The line then does not say how new their data is.

Every restore requires `table_lineage` on the backed-up table. Fresh directories enable it by default. If it is missing, enable it on the source and take another backup.

## 3. Inspect a backup

Serve a backup without restoring it:

```sh
chunkdb_server --read-only --data-dir /backups/snapshot
```

At startup the server checks every file against the backup inventory, so it reads the whole backup once. A missing, changed or extra file, or an incomplete backup, refuses the start. Reads return each table at its cut, and logins use the users and rights in the backup. Nothing in the backup is written, so it can still be verified and restored. Keep the files unchanged while serving them: a chunk file removed later reads as absent. Statements that change anything are refused. See [Read-only](SERVER_FLAGS.md#read-only).

## Contents and space

Backups include definitions, schema history, images, WAL prefixes, users, rights, slots, completed migration records and retained request IDs. They exclude feed archives, secondary index files, server settings and TLS keys. The writer rebuilds the indexes of a restored table. Protect backups as sensitive data.

Allow space for the copied images and WAL prefixes, plus a temporary restore copy. During copying, retained source files can continue consuming disk space even after checkpoints replace their live names. A failed or interrupted backup can leave them in `.chunkdb.backups` inside the data directory. The next backup or server start removes them and logs a warning for anything it cannot remove.

[Docker](DOCKER.md) uses `/var/lib/chunkdb/backups` by default. Mount writable storage there to keep backups outside the live volume.

See [Server statements](reference/SERVER.md), [Storage format](STORAGE_FORMAT.md), and [Durability](DURABILITY_CONTRACT.md).
