# Back up and restore data

Use BACKUP or MANAGES USERS to copy a running server. Set `--backup-dir` for BACKUP TO and online table restore. BACKUP STREAM needs no `--backup-dir`. The example uses the first administrator `admin` on a fresh server with default table settings. Counts and bytes depend on the files captured.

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

The backup records a revision for each captured table. In a multi-table backup those revisions represent one cut of the catalog's table data, with each committed transaction included whole.
For a multi-table backup, the server pauses table admission to capture the revisions. Ordinary writes can continue while it links and copies the files.
Tables created after capture are outside the backup.

### Download a backup

Run `BACKUP STREAM` with a client that implements the [stream reply](protocol/backup-stream.md). It captures the same cut as BACKUP TO. For tables using `shared_durability_log`, a stream stores native WAL and restores to native WAL. Use BACKUP TO to preserve shared durability.

Write the nonempty bulk payloads in order to a private file, validate the container and publish it only after receiving the empty terminator.

```sh
chunkdb_restore snapshot.ckstream /var/lib/chunkdb/restored
```

`chunkdb_restore` checks a stream file and unpacks it to a private sibling of the restore destination before running the usual restore. Allow space for both the unpacked backup and the temporary restore copy. The server needs room in its data directory for a private validated copy during transfer.

If offline restore stops during extraction or installation, rerun the stream restore with the same destination. Before unpacking again, the tool reports and removes abandoned inputs in `.chunkdb.backup-input.*` after checking the destination, directory identities, ownership record and exclusive lock. A running restore keeps its input.

If the tool cannot verify ownership or reports a separate installation copy in `.chunkdb.restore.*`, stop all restores and inspect the reported path. Remove only a copy you have independently identified as abandoned. Check any installed destination separately with `chunkdb_verify`.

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
The restored table rebuilds present-block counts from the backed-up images and WAL. The per-chunk count files are derived from that state and are omitted from the backup.
Restore needs an absent or empty destination that does not overlap its source.
If another process creates a file at the destination during restore, publication fails and the file stays in place.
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

Both offline restore and RESTORE TABLE require `table_lineage` on the backed-up table. Fresh directories enable it by default. If it is missing, enable it on the source and take another backup.

### Restore to a WAL archive seal

Use a BACKUP TO directory from the same data directory and the capture timestamp from the chosen `seal.<timestamp>` archive record.
Take the backup after the first successful seal with archiving enabled.
`--seal-ms` accepts seal formats 3, 4 and 5. For `--until-revision`, take a fresh directory backup after the writer publishes a format 4 or 5 seal.
If the selected seal records a retained deletion floor, it must match the backup. Take a new backup after compaction advances the floor.
The backup records that chain's identity and its latest published seal at capture, and the archive must retain the chain from the selected seal back to that anchor.
Starting a new chain requires a new backup for roll-forward.

```sh
chunkdb_verify --archive /backups/archive
chunkdb_restore /backups/snapshot /var/lib/chunkdb/restored --archive /backups/archive --seal-ms 1760000000000
```

Restore rolls each sealed table forward to the revision recorded for it and prints a diagnostic for every busy, fenced or otherwise unsealed table it omits.
Archive restore refuses a backup that skipped damaged chunks of any table it would restore.
If a restored table's archived manifest contains secondary index definitions, the restored catalog records the index feature and the writer rebuilds the derived index files on open.
Archive restore enables `write_tags` in the restored catalog and tables when a selected table manifest enables it or the restored WAL prefix contains a tagged write.
The diagnostic gives the table's last sealed revision when known and its fence reason when present.
Point the tools at a complete local copy if you shipped the archive with `--archive-command`.
The archive path you specify may be a symlink; restore and verification refuse symlinks and reparse points in the archive paths they open below that root.

### Incremental backup and point-in-time restore by revision

An incremental backup consists of a full `BACKUP TO` directory and the sealed WAL the server archives after it. Keep the backup's anchor seal and the archive chain that follows it. The server must publish at least one seal before you take the full backup.

For a local example, start a loopback writer with archiving enabled.

```sh
chunkdb_server --listen-uri chunk://127.0.0.1:4242/ --auth none --data-dir ./data --backup-dir ./backups --archive-dir ./archive
```

In another terminal, create the example table and check for the first seal.

```sh
export CHUNKDB_URI=chunk://127.0.0.1:4242/
chunk-cli --uri "$CHUNKDB_URI" 'CREATE TABLE IF NOT EXISTS world (kind u8) CHUNK 2 x 2'
chunk-cli --uri "$CHUNKDB_URI" 'SET BLOCK 0 0 IN world kind = 1'
chunk-cli --uri "$CHUNKDB_URI" 'SHOW STATUS'
```

Once `archive.last_seal_ms` is nonzero, take the full backup and write another change.

```sh
chunk-cli --uri "$CHUNKDB_URI" "BACKUP TO 'snapshot'"
chunk-cli --uri "$CHUNKDB_URI" 'SET BLOCK 0 0 IN world kind = 2'
```

Use `SHOW STATUS` again and wait until `archive.tables` includes the new revision for `world`. Use that revision or an earlier one at or above the backup's cut. Use a new destination directory or an empty one.

```sh
chunk-cli --uri "$CHUNKDB_URI" 'SHOW STATUS'
chunkdb_verify --archive ./archive
printf 'Revision to restore: '
read -r revision
chunkdb_restore ./backups/snapshot ./restored --archive ./archive --until-revision "$revision" --table world
```

`--until-revision` restores one table through the requested revision, inclusive. Every chunk of a transaction at that revision is included. If the number belongs to an unused revision, the result includes the earlier commits. Omit `--table` when the backup holds only one table. The first seal covering the requested revision supplies the table's name and schema, the users and the migrations ledger. Restore prints the new epoch and the exact fork revision. The new directory starts its own archive chain.

An out-of-range error reports the available range for the table. If tombstone compaction advances the deletion floor, or a follower restart moves its sealed revision backwards, earlier covered cuts remain available. Take a fresh backup to restore from after that boundary.

A broken chain, missing archive file or mismatched chunk base stops the restore. The server refuses an incomplete destination. After correcting the error or after an interruption, rerun the same command to recover it. If the generation was already installed and synced, a matching retry can finish publication after retention prunes the seal chain. Keep the original backup marker for that retry. If restore reports an unknown publication outcome after removing the guard, it preserves the installed files. See the [offline restore options](reference/server/archive-restore.md#offline-restore-with-a-wal-archive).

### Restore an incremental backup by commit time

Use the same full backup plus archived WAL. Enable time certification as an administrator on `*`, then restart the writer with the same archive configuration.

```sh
chunk-cli --uri "$CHUNKDB_URI" "ENABLE FEATURE 'wal_archive_time'"
```

Take a fresh `BACKUP TO` snapshot after the restarted writer publishes its first format-5 seal. Choose a UTC Unix timestamp in **milliseconds** at or after the backup cut. Wait until `SHOW STATUS` reports `archive.last_seal_ms` at or after the request and a `time_bound_ms` strictly greater than the request for each table you want to restore. A pass can leave a table without a time bound while requests are active.

```sh
chunk-cli --uri "$CHUNKDB_URI" 'SHOW STATUS'
chunkdb_verify --archive ./archive
printf 'Unix milliseconds to restore: '
read -r until_ms
chunkdb_restore ./backups/snapshot ./restored-at-time --archive ./archive --until-time "$until_ms"
```

Restore uses the catalog names, users and migrations ledger captured at the latest seal at or before the timestamp. For each table it includes the entire WAL revision prefix through the requested time, inclusive. The first revision with a WAL commit time greater than the request ends the prefix. A later revision with an earlier timestamp still falls outside it. A transaction at the boundary is included or excluded in full. If an included frame needs a schema newer than the catalog cut, the archive must contain a seal with that exact schema by the certifying seal. Otherwise restore refuses the cut. The tool prints the new epoch and exact fork revision of each restored table.

By default the command restores the whole catalog and needs coverage for every table in that catalog cut. Add `--table world` to restore only that table by its name at the cut. A follower cannot certify time coverage with its local clock. Select a primary table or use `--until-revision` for a follower. The error lists the available inclusive time ranges, which can have gaps when a table is unavailable at a catalog cut. Take a new backup after a chain change or after tombstone compaction advances a table's deletion floor. The same guarded-destination retry rules apply to timestamp restore.

## 3. Inspect a backup

Serve a backup without restoring it:

```sh
chunkdb_server --read-only --data-dir /backups/snapshot
```

At startup the server checks every file against the backup inventory, so it reads the whole backup once.
A missing, changed or extra file, or an incomplete backup, refuses the start.
Reads return each table at its cut, and logins use the users and rights in the backup.
Nothing in the backup is written, and the users file keeps its permissions, so the backup can still be verified and restored.
The full inventory check runs only at startup. Keep the backup unchanged while serving it. Removing chunk files can make a chunk read as absent.
Statements that change anything are refused; see [Read-only](SERVER_FLAGS.md#read-only).

## 4. Restore one table into a running server

```text
RESTORE TABLE world FROM 'snapshot' AS world_restored
SWAP TABLES world, world_restored
DROP TABLE world_restored
```

RESTORE TABLE copies one table of a completed backup under `--backup-dir` into a new table while the server keeps serving; it needs MANAGES USERS, ADMIN on `*`, or BACKUP and ADMIN on the new name, a matching prefix or `*`; the restored table falls under the grants that match its new name.
The new table gets a new epoch with the backed-up epoch and cut as its lineage and appears when publication succeeds. An interruption before publication leaves the table name unused. A writer restart removes abandoned staging data.
Server shutdown, CANCEL, KILL CONNECTION or a statement timeout can stop an online restore before its publication decision. A client disconnect alone leaves the restore running. Use SHOW CONNECTIONS to see the copy's progress.
The backed-up table must have `table_lineage` and options the server's option flags allow.
`commit_groups` follows the destination directory's owner.
If the backup claims `commit_groups`, RESTORE TABLE requires its inventory to include the matching INACTIVE owner root.
RESTORE TABLE can bring a table from a backup taken before `write_tags` was enabled into a directory that enables it. A backup that requires `write_tags` needs the feature enabled at the destination.
An indexed table also requires `secondary_indexes` at the destination and an exclusive writer. The backup carries its definitions and the writer rebuilds the index files.

A table with `shared_durability_log` keeps that feature and requires a single-process destination with WAL archiving off. Other table features must match the destination.

SWAP TABLES then exchanges the names as one durable operation, and DROP TABLE removes the replaced data now under the other name.
A consumer of `world` then sees the restored epoch and resumes by its [lineage](CHANGE_FEED.md) or receives resync.
After the swap, `world` reports each unchanged chunk at a version above every version it gave before, so an IF VERSION write with a version read before the swap is refused; read the chunk again first.
SWAP TABLES, ALTER TABLE ... RENAME TO or RESTORE TABLE can invalidate earlier versions even if the statement fails, so read the chunk again before retrying a conditional write.
See [Tables](reference/tables/table-names.md) for SWAP TABLES.

## 5. Restore one table offline

With the server stopped, `chunkdb_restore --table` adds one table from a directory backup to a data directory as a new table:

```sh
chunkdb_restore --table world --as world_restored /backups/snapshot /var/lib/chunkdb
```

The destination may be an existing data directory or an absent or empty directory that will hold only this table and no users.
As with RESTORE TABLE, the table gets a new epoch with the backed-up epoch and cut as its lineage, requires the destination's table features, and appears only once complete.
If the restore stops before publication in an existing data directory, the next writer start removes the staged table.
For an absent or empty destination, restore prepares the data directory in a private sibling and publishes it only when complete.
After a crash before publication, the destination has no restored table, and you can remove the unused `.chunkdb.restore-table.*` sibling once the restore has stopped.
After a crash during or after publication, the destination may contain the complete restored table.
Users, grants and migration records of the backup are not restored; the table falls under the grants that match its name.
Opening the data directory opens each of its tables, so a table that does not open, such as one with a damaged chunk, stops the restore; quarantine that chunk first.
Primary tables with `expire_column` start expiry sweeps when the writer server starts after the offline restore.

`--area cx0 cy0 TO cx1 cy1` restores only the chunks in that range, with a third coordinate on each side for a three-dimensional table.
The restored table has no data, tombstones or other chunk identities outside the area.
If the area discards any chunk files or coordinate-index records, the restore marks the cut as ineligible for resume. A watch started with AFTER from the parent epoch receives `resync`, even at the exact backup cut. Rebuild consumer state from the restored table and remove chunks missing from the new baseline.
A transaction or a multi-chunk follower APPLY commits all its chunks at one revision. An area that holds only some of them splits that commit, and restore refuses it and names the revisions.
`--allow-split` restores such an area anyway and prints the split revisions.
Restore finds them in the revisions the backed-up images and WAL frames still hold, so a commit an image has since absorbed is not found.
Standalone block and chunk writes affect one chunk per revision. MIGRATE changes metadata and creates no multi-chunk data commit.
A tombstone keeps the revision of the commit that emptied its chunk and counts too.

### Split transactions

A backup cut holds every cross-table transaction whole or not at all, so restoring the whole backup never splits one.
Restoring one table with `--table` or RESTORE TABLE leaves the other tables' parts out. Restore refuses it and names the transaction IDs when the table's backed-up WAL still names a transaction that also changed another table of the backup.
`--allow-split`, or `ALLOW SPLIT` in the statement, restores the table anyway and prints or returns those IDs.
As for areas, a transaction that a checkpoint has absorbed into chunk images is no longer named and is not found. A table that was dropped before the backup does not count. Archive restore of one table with `--until-revision` or `--until-time` does not check for split transactions.

## Repair damaged chunks

CHECK TABLE finds damaged chunk files while the server keeps serving:

```text
CHECK TABLE world
```

It lists each damaged chunk with its coordinates, the damaged file and the `chunkdb_verify` code; see [Tables](reference/tables/check-table.md).
It needs ADMIN on the table or MONITOR.

A damaged chunk refuses BACKUP TO; SKIP DAMAGED backs up the other chunks:

```text
BACKUP TO 'without-damage' SKIP DAMAGED
```

The reply's `skipped` list and the backup's completion record name each chunk left out; `chunkdb_verify` reports each as warning `backup_chunk_skipped`.
Rebuild consumer state for each restored table with skipped chunks. A watch with or without a slot receives `resync` for an AFTER position from that table's parent epoch, even at the exact backup cut. Tables with no skipped chunks follow the usual resume rules.

For a damaged primary chunk in a standalone directory, stop the server before quarantine. The tool refuses managed replication directories and tables marked `shared_durability_log`, even with `--force`.

```sh
chunkdb_admin --data-dir /var/lib/chunkdb quarantine --table world --chunk 3 -1
```

It moves the chunk's image and WAL into `tables/world/.chunkdb.quarantine/` with a record of them, so the table opens without the chunk.
Quarantine ends the current WAL archive chain; take a new backup after archiving publishes its first seal on restart.
The chunk then reads as absent, or as its retained deletion, and takes new writes.
Each healthy slot and all of its partitions are marked to resync on the next watch without AFTER.
It refuses a chunk that passes the checks unless you add `--force`.
It also refuses a chunk whose WAL a pending recovery needs, or whose deletion the coordinate inventory does not list yet, because opening the table needs its files; restore the table from a backup then.
If a swap or promotion is pending, start the exclusive writer to finish recovery. Stop it before retrying quarantine.
For a damaged follower, see [Resume or rebuild](REPLICATION.md#resume-or-rebuild) to preserve the correspondence between its data and its replication position.
If it stops partway, run it again before starting the server; until then `chunkdb_verify` warns `quarantine_interrupted`.
If a saved file is missing or differs from its quarantine record, the rerun refuses to remove any remaining live files.
A run after a finished one reports the chunk as already quarantined.
The moved files stay for inspection; `chunkdb_verify` lists them as `chunk_quarantined`, and you delete the entry when you no longer need it.

Restore the chunk offline under another table name.

```sh
chunkdb_restore --table world --as world_repair --area 3 -1 TO 3 -1 /backups/snapshot /var/lib/chunkdb
```

Start the server and set `CHUNKDB_URI` to its administrator URI. When the two tables have matching [schemas and schema versions](protocol/chunk-form.md), copy the chunk with the [CLI](reference/chunks/examples.md).

```sh
chunk-cli --uri "$CHUNKDB_URI" --out chunk.bin 'GET CHUNK 3 -1 FROM world_repair'
chunk-cli --uri "$CHUNKDB_URI" --in chunk.bin 'SET CHUNK 3 -1 IN world $1'
```

Then drop `world_repair`.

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
- A damaged chunk: see [Repair damaged chunks](#repair-damaged-chunks).
- Unfinished migration recovery: restart the writer before taking another backup.
- A fenced table: run RECOVER TABLE before taking another backup.
- `OUTCOME_UNKNOWN` from BACKUP TO, or exit status 3 from `chunkdb_restore`: publication may have happened. Verify the destination before deciding whether to use it.
- A failed RESTORE TABLE can leave the new name fenced if publication succeeded and the server could not undo it. Check DESCRIBE and [RECOVER TABLE](reference/tables/recovery.md) before retrying.
- RESTORE TABLE `TABLE_EXISTS`: restore under another name with AS.
- RESTORE TABLE refusing features or options: restore offline with `chunkdb_restore`, or enable the feature on this server first.
- `chunkdb_restore --area` naming split revisions: choose an area that holds every chunk of those commits, or add `--allow-split`.
- `chunkdb_restore --table` or RESTORE TABLE naming split transactions: restore the whole backup, or add `--allow-split` or `ALLOW SPLIT`.
- RESTORE TABLE `INVALID_ARGUMENT` for a missing backup names the backup. Check its name relative to `--backup-dir`.
- `DISK_FULL reason=disk_full`: BACKUP TO uses space on both the server data filesystem for staging and the backup destination filesystem. RESTORE TABLE writes to the server data filesystem. The server logs the path for a failed copy or staging-file replacement at error level. Free space on that filesystem before retrying.

Stopping the server aborts unfinished backups. BACKUP TO continues after a client disconnect.
See [Server statements](reference/SERVER.md), [Storage format](STORAGE_FORMAT.md), and [Durability](DURABILITY_CONTRACT.md).
