# Incremental backup and point-in-time restore

An incremental backup is a full `BACKUP TO` directory and the sealed WAL the server archives after it. Keep the backup and every seal that follows it in the same archive chain. The server must publish at least one seal before you take the full backup, and a new chain needs a new backup. Archive restore refuses a backup that skipped damaged chunks of a table it would restore.

## Archive and back up

Start a loopback writer with archiving enabled.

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

## Restore to a revision

Run SHOW STATUS until `archive.tables` includes the new revision for `world`. Use that revision or an earlier one at or above the backup's cut, and an absent or empty destination.

```sh
chunk-cli --uri "$CHUNKDB_URI" 'SHOW STATUS'
chunkdb_verify --archive ./archive
printf 'Revision to restore: '
read -r revision
chunkdb_restore ./backups/snapshot ./restored --archive ./archive --until-revision "$revision" --table world
```

`--until-revision` restores one table through the requested revision, inclusive, with every chunk of a transaction at that revision. An unused revision number gives the commits before it. Omit `--table` when the backup holds only one table. The first seal covering the revision supplies the table's name and schema, the users and the migrations ledger. Restore prints the new epoch and the exact fork revision.

An out-of-range error reports the available range. The range ends where tombstone compaction advanced the deletion floor or a follower restart moved its sealed revision backwards. Take a fresh backup to restore from after that point.

## Restore to a time

Enable time certification as an administrator on `*`, then restart the writer with the same archive configuration.

```sh
chunk-cli --uri "$CHUNKDB_URI" "ENABLE FEATURE 'wal_archive_time'"
```

Take a fresh `BACKUP TO` snapshot after the restarted writer publishes a seal. Choose a UTC Unix timestamp in **milliseconds** at or after the backup cut. Wait until SHOW STATUS reports `archive.last_seal_ms` at or after it and a `time_bound_ms` strictly greater than it for each table you want to restore. A pass can leave a table without a time bound while requests are active. After three such passes the next one pauses the table for up to 50 ms to get one, so a busy table is usually a few passes behind. Under a constant load of many sessions that commit over several tables or write with request IDs, 50 ms can be too short in every try. The table then gets no time bound until the load drops. Its seals are still published, so `--seal-ms` and `--until-revision` work.

```sh
chunk-cli --uri "$CHUNKDB_URI" 'SHOW STATUS'
chunkdb_verify --archive ./archive
printf 'Unix milliseconds to restore: '
read -r until_ms
chunkdb_restore ./backups/snapshot ./restored-at-time --archive ./archive --until-time "$until_ms"
```

Restore uses the catalog names, users and migrations ledger of the latest seal at or before the timestamp. For each table it includes the WAL revisions before the first commit stamped later than the timestamp. A later revision with an earlier timestamp still falls outside. A transaction at the boundary is included or excluded in full.

The command restores the whole catalog and needs coverage for every table in it. Add `--table world` to restore only that table by its name at the cut. A follower cannot certify time coverage, so use `--until-revision` for a follower. The error lists the available inclusive time ranges, which can have gaps.

## Restore to a seal

`--seal-ms` restores every table sealed in one record. Use the capture timestamp in the name of the chosen `seal.<timestamp>` file.

```sh
chunkdb_restore ./backups/snapshot ./restored-at-seal --archive ./archive --seal-ms 1760000000000
```

Restore prints a diagnostic for every busy, fenced or otherwise unsealed table it omits, with its last sealed revision when known.

## Transactions over several tables

Restore keeps each transaction that changed several tables in all of its restored tables or in none. A seal can cover such a transaction in one table and not yet in another. `--seal-ms` and `--until-time` then end the first table before that transaction, and restore prints the table, both revisions and the transaction. The later changes of this table are left out too. Choose a later restore point to include them.

A restore that leaves out a table of a transaction is refused and names the transactions. This happens with `--table`, with `--until-revision`, and with `--seal-ms` when the seal omits a table. Restore the whole catalog with `--until-time` instead, or add `--allow-split` to restore the part anyway. Restore then prints the transactions that it split. A transaction that a checkpoint has absorbed into the chunk images of the backup is not found. A table that was dropped before the restore point does not count.

## Request IDs

The restored server answers a repeat of a [request ID](../protocol/request-ids.md) whose commit it holds. A commit after the restore point is not there, so its repeat is applied as a new request. Restore prints the number of kept results.

The server applies `--request-id-window-ms` when it starts, 10 minutes by default, so most results have expired by then. If clients still repeat requests from before the restore, raise the flag for the first start above the time that has passed since the restore point.

## If restore stops

A broken chain, a missing archive file or a mismatched chunk base stops the restore, and the server refuses the incomplete destination. Correct the error and run the same command again. If the generation was already installed, the retry can finish publication even after retention pruned the seals. Keep the original backup for that retry.

Point the tools at a complete local copy if you ship the archive with `--archive-command`. The archive path itself may be a symlink. Links and reparse points below it are refused. The restored directory starts its own archive chain. See the [option reference](../reference/server/archive-restore.md) and [WAL archive flags](../SERVER_FLAGS.md#wal-archive).

[Back up and restore data](../BACKUP.md)
