# Offline restore with a WAL archive

```text
chunkdb_restore <backup-directory> <data-dir> --archive <path> --seal-ms <capture-ms>
chunkdb_restore <backup-directory> <data-dir> --archive <path> --until-revision <revision> [--table <table>]
chunkdb_restore <backup-directory> <data-dir> --archive <path> --until-time <unix-ms> [--table <table>]
```

Use an anchored `BACKUP TO` directory, the local archive path and a separate destination. Choose one restore point. Every archive restore mode rejects a backup containing a `shared_durability_log` table, even when `--table` selects another table.

- `--seal-ms` takes the nonzero capture time in the seal filename, in Unix milliseconds, and restores each table sealed in that record. It accepts seal formats 3, 4, and 5 and checks the selected seal's retained deletion floor where recorded.
- `--until-revision` takes an unsigned decimal table revision and requires a format 4 or 5 archive anchor. It restores one table up to and including that revision. The available range starts at the backup cut and ends at the last compatible sealed revision before any increase in the retained deletion floor or regression of a follower's sealed revision.
- `--until-time` takes unsigned decimal UTC Unix milliseconds and requires a backup taken after a format-5 seal. It restores the catalog from the newest seal captured at or before the requested time. For each selected table it restores the revision prefix before the first commit stamped later than the requested time in the WAL. The request itself is inclusive. Every selected table must have a compatible seal that certifies a strictly later time bound. If the replay requires a newer schema than the catalog cut, the archive must contain a seal with that exact schema at or before the certifying seal. Out-of-range errors show the available inclusive time ranges. Table transactions stay whole.
- `--table` selects the name in the backup for `--until-revision` and is required when that backup has more than one table. The first seal covering the requested revision determines the restored name. With `--until-time`, `--table` selects one table by its name in the chosen catalog seal. Omit it to restore the whole catalog. A follower has no time bounds.

Archive restore refuses `--as`, `--area` and `--allow-split`. For the backup, verification and retry commands, see [Incremental backup and point-in-time restore by revision](../../BACKUP.md#incremental-backup-and-point-in-time-restore-by-revision) and [Restore an incremental backup by commit time](../../BACKUP.md#restore-an-incremental-backup-by-commit-time).

[Server reference index](../SERVER.md)
