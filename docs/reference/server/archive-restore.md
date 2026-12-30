# Offline restore with a WAL archive

```text
chunkdb_restore <backup-directory> <data-dir> --archive <path> --seal-ms <capture-ms> [--allow-split]
chunkdb_restore <backup-directory> <data-dir> --archive <path> --until-revision <revision> [--table <table>] [--allow-split]
chunkdb_restore <backup-directory> <data-dir> --archive <path> --until-time <unix-ms> [--table <table>] [--allow-split]
```

Use a `BACKUP TO` directory taken after the archive chain's first seal, the local archive path and a separate destination. Choose one restore point. Every mode rejects a backup that contains a `shared_durability_log` table, even when `--table` selects another table.

- `--seal-ms` takes the nonzero capture time in the seal filename, in Unix milliseconds, and restores each table sealed in that record. The seal's retained deletion floor must match the backup, so take a new backup after tombstone compaction.
- `--until-revision` takes an unsigned decimal table revision. It restores one table up to and including that revision. The available range starts at the backup cut and ends at the last compatible sealed revision before any increase in the retained deletion floor or regression of a follower's sealed revision.
- `--until-time` takes unsigned decimal UTC Unix milliseconds and requires a backup taken after a seal that certifies times, which needs the `wal_archive_time` feature. It restores the catalog from the newest seal captured at or before the requested time. For each selected table it restores the revision prefix before the first commit stamped later than that time. Every selected table must have a seal that certifies a strictly later time bound. A follower has no time bounds.
- `--table` selects the name in the backup for `--until-revision` and is required when that backup has more than one table. The first seal covering the requested revision determines the restored name. With `--until-time`, it selects one table by its name in the chosen catalog seal. Omit it to restore the whole catalog.
- `--allow-split` restores tables although a transaction also changed a table that the restore leaves out, and prints these transactions. Without it such a restore is refused.

With `--seal-ms`, and with `--until-time` for the whole catalog, a table can end before the selected point, so that each transaction over several tables is in all of its restored tables or in none. The tool prints a line for each moved cut. See [Transactions over several tables](../../backup/point-in-time.md#transactions-over-several-tables).

Restore keeps the results of [request IDs](../../protocol/request-ids.md) whose commits the restored tables hold and that were known at the restore point, and prints their number. With `--table` and `--until-revision` it keeps only the results of commits that changed no other table. If the backup is older than the `commit_groups` feature and the restore would have to keep a result, it stops and asks for a new backup.

If the replay requires a newer schema than the catalog cut of `--until-time`, the archive must contain a seal with that exact schema at or before the certifying seal. Otherwise restore refuses the cut.

Archive restore refuses `--as` and `--area`, and `--seal-ms` refuses `--table`. The exit status is 0 on success, 1 on failure, 2 for invalid arguments and 3 when publication may have happened.

If a restored table has secondary index definitions, the writer rebuilds the index files on open. The restored directory enables `write_tags` when a restored table or its replayed WAL uses it.

For the backup, verification and retry commands, see [Incremental backup and point-in-time restore](../../backup/point-in-time.md).

[Server reference index](../SERVER.md)
