# Back up and restore data

You copy a running server and restore its data into a new directory.
Use a connection with BACKUP or MANAGES USERS. Set `--backup-dir` for BACKUP TO or to restore a table online.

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

The destination is relative to `--backup-dir` and must be absent or empty, outside the live data directory.
Use `/` separators; rooted paths, backslashes, `..` components, and symbolic links or Windows reparse points below the resolved backup directory are refused.
Missing parents are created with owner-only permissions.
On Linux and macOS, `--backup-dir` itself, every existing directory below it and an existing destination must belong to the server user or root and must not be writable by group or others.
Such a directory is refused, not changed; directories above `--backup-dir` are not checked.
The configured backup and data directories themselves may use symbolic links, Windows directory junctions or extended-length (`\\?\`) paths.

Writes continue during copying.
Each table has its own cut, a revision through which all its committed changes are included.
Transactions are included whole, but table cuts need not share one instant.
Tables created after capture or dropped before capture completes can be omitted.

### Download a backup

Run `BACKUP STREAM` on a connection whose client implements the [stream reply](PROTOCOL.md#backup-stream). It sends the full catalog and uses the same per-table cuts and inventory as BACKUP TO.
Write the nonempty bulk payloads in order to a private file, validate the container, and only publish the file after receiving the empty terminator. Protect the file as you would a directory backup.

```sh
chunkdb_restore snapshot.ckstream /var/lib/chunkdb/restored
```

`chunkdb_restore` checks a stream file and unpacks it to a private sibling of the restore destination before running the usual restore. Allow space for both the unpacked backup and the temporary restore copy. The server needs room in its data directory for a private validated copy during transfer.
Use SHOW CONNECTIONS from another connection to see the file and byte counts. A cancelled transfer or one that loses its connection is incomplete and must be taken again.

## 2. Verify and restore

The check below uses the backup and data directories you configured:

```sh
chunkdb_verify --data-dir /backups/snapshot
chunkdb_restore /backups/snapshot /var/lib/chunkdb/restored
chunkdb_server --data-dir /var/lib/chunkdb/restored
```

Verification checks inventory, checksums, table cuts, and storage integrity without modifying the backup.
The backup includes both column domains, coordinate-index boundaries, retained tombstones, and their deletion floors.
Restore needs an absent or empty destination outside the backup directory.
Stop any server intended to use that destination first.
A server started without `--read-only` refuses a backup directory.

Restored tables receive new epochs, meaning new identities for feed consumers.
Saved slot names start at their restored table cuts, without previous archived history; a slot's next watch without AFTER starts with resync.
Each table records its immediate parent epoch and backup cut as its **lineage**.

Consumers exactly at that parent cut can continue when the completed cut or retained history proves no changes are missing.
Earlier positions need their retained replay prefix; an unrelated epoch or unavailable prefix requires rebuilding after a lineage-bearing resync.
Users retain passwords and rights; completed migrations retain names, text, and order.

Restore publishes a checked successor clock before exposing the new epoch; it preserves committed chunk revisions.
It also preserves chunk commit times and deletion floors while rebinding every index and log to the new table identity.
After later crashes or restarts, missing chunk files cannot prove that no history was lost.
Without durable proof, an exact-cut request also resyncs.
Restore, offline or with RESTORE TABLE, refuses a backed-up table without `table_lineage`; every table a 2.0 build creates has it.

### Restore to a WAL archive seal

Use a BACKUP TO directory from the same data directory and the capture timestamp from the chosen `seal.<timestamp>` archive record.
Take the backup after the first successful seal with archiving enabled.
The backup records that chain's identity and its latest published seal at capture, and the archive must retain the chain from the selected seal back to that anchor.
Starting a new chain requires a new backup for roll-forward.

```sh
chunkdb_verify --archive /backups/archive
chunkdb_restore /backups/snapshot /var/lib/chunkdb/restored --archive /backups/archive --seal-ms 1760000000000
```

Restore rolls each sealed table forward to the revision recorded for it and prints a diagnostic for every busy, fenced or otherwise unsealed table it omits.
The diagnostic gives the table's last sealed revision when known and its fence reason when present.
Point the tools at a complete local copy if you shipped the archive with `--archive-command`.
The archive path you specify may be a symlink; restore and verification refuse symlinks and reparse points in the archive paths they open below that root.

## 3. Inspect a backup

Serve a backup without restoring it:

```sh
chunkdb_server --read-only --data-dir /backups/snapshot
```

At startup the server checks every file against the backup inventory, so it reads the whole backup once.
A missing, changed or extra file, or an incomplete backup, refuses the start.
Reads return each table at its cut, and logins use the users and rights in the backup.
Nothing in the backup is written, and the users file keeps its permissions, so the backup can still be verified and restored.
The inventory check runs only at startup: a file changed or removed while the server runs is not noticed, and a chunk whose files were removed then reads as absent.
Statements that change anything are refused; see [Read-only](SERVER_FLAGS.md#read-only).

## 4. Restore one table into a running server

```text
RESTORE TABLE world FROM 'snapshot' AS world_restored
SWAP TABLES world, world_restored
DROP TABLE world_restored
```

RESTORE TABLE copies one table of a completed backup under `--backup-dir` into a new table while the server keeps serving; it needs MANAGES USERS, ADMIN on `*`, or BACKUP and ADMIN on the new name, a matching prefix or `*`; the restored table falls under the grants that match its new name.
The new table gets a new epoch with the backed-up epoch and cut as its lineage, and appears only once it is complete; a failure or crash before then leaves nothing behind.
Server shutdown, CANCEL, KILL CONNECTION or a statement timeout cancels a running restore before it publishes the table; a client disconnect does not, and the server log reports each tenth of the copied bytes.
The backed-up table must have `table_lineage` and options the server's option flags allow.
Its other table features must match the destination except for `commit_groups`, which follows the destination directory's owner.
If the backup claims `commit_groups`, RESTORE TABLE requires its inventory to include the matching INACTIVE owner root.
SWAP TABLES then exchanges the names as one durable operation, and DROP TABLE removes the replaced data now under the other name.
A consumer of `world` then sees the restored epoch and resumes by its [lineage](CHANGE_FEED.md) or receives resync.
After the swap, `world` reports each unchanged chunk at a version above every version it gave before, so an IF VERSION write with a version read before the swap is refused; read the chunk again first.
SWAP TABLES, ALTER TABLE ... RENAME TO or RESTORE TABLE can invalidate earlier versions even if the statement fails, so read the chunk again before retrying a conditional write.
See [Tables](reference/TABLES.md) for SWAP TABLES.

## Contents and space

Backups include definitions, schema history, images, WAL prefixes, users, rights, slots, and completed migration records.
They exclude feed archives, server settings, and TLS keys.
Protect backups as sensitive data.
Allow space for the copied images and WAL prefixes, plus a temporary restore copy.

During copying, retained source files can continue consuming disk space even after checkpoints replace their live names.
A failed or interrupted backup can leave them in `.chunkdb.backups` inside the data directory.
The next backup or server start removes them.
The server logs a warning for anything it cannot remove.
[Docker](DOCKER.md) uses `/var/lib/chunkdb/backups` by default; mount writable storage there to keep backups outside the live volume.

## If it fails

- `BUSY`: wait for the existing backup to finish.
- Missing directory backup configuration. Set `--backup-dir` before starting the server to use BACKUP TO or RESTORE TABLE.
- Unsafe or nonempty destination: choose an empty path under the backup directory.
- Backup directory not owned by the server user or root, or writable by group or others: the error names it; remove group and other write access, for example `chmod 755`, or choose another path.
- Incomplete backup: remove that failed destination before retrying; it cannot be restored.
- Unfinished migration recovery: restart the writer before taking another backup.
- A fenced table: run RECOVER TABLE before taking another backup.
- Unknown restore publication outcome: verify the destination before deciding whether to remove or use it.
- RESTORE TABLE `TABLE_EXISTS`: restore under another name with AS.
- RESTORE TABLE refusing features or options: restore offline with `chunkdb_restore`, or enable the feature on this server first.

Stopping the server aborts unfinished backups. BACKUP TO continues after a client disconnect.
See [Server statements](reference/SERVER.md), [Storage format](STORAGE_FORMAT.md), and [Durability](DURABILITY_CONTRACT.md).
