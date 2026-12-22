# Rebuild a lost version clock

A writer refuses an invalid `tables/<name>/chunkdb.version` clock or `.chunkdb.initialized` marker, and a missing clock beside an existing marker. A valid clock can recreate a missing marker. With both files missing, initialization requires a complete startup inventory showing no chunk artifacts and no [watch recovery record](storage-format/revision-bookkeeping.md#watch-recovery-record). A writer also refuses a missing clock beside that record, or a clock below it.

Restore a consistent [backup](BACKUP.md) if possible. Before rebuilding, resolve permission, disk and traversal errors. The tool needs a readable table inventory and access to each existing clock.

## Docker

These commands use the container and volume from [Quick start](QUICK_START.md).
The rebuild container uses the stopped server's hostname so it can acquire the writer lock for that volume.

```sh
docker stop chunkdb-quickstart
server_hostname=$(docker inspect --format '{{.Config.Hostname}}' chunkdb-quickstart)
docker run --rm --hostname "$server_hostname" --entrypoint chunkdb_admin \
  -v chunkdb-quickstart-data:/var/lib/chunkdb ghcr.io/chunkdb/chunkdb:2 \
  --data-dir /var/lib/chunkdb/data rebuild-version-clock
docker start chunkdb-quickstart
```

## Downloaded server

Stop the server, then run:

```sh
./chunkdb_admin --data-dir ./data rebuild-version-clock
```

```output
table world: rebuilt, next revision 4294967813, highest on disk 517
```

The tool prints one line per table, then you start the server again.
The next write of a table gets a revision at or above its printed next revision.

## What the rebuild does

- It needs the exclusive writer lock on a standalone directory. It refuses managed replication directories and any table with `shared_durability_log` before replacing clocks.
- It runs the `chunkdb_verify` checks on authoritative table records and writes their findings to standard error. Secondary index runs are derived from those records.
- It reads the highest revision of chunk images, WALs, archived WALs and their bases, coordinate files, transaction intents, slot positions, the restore lineage and the watch recovery record.
- Errors other than a missing or malformed clock or initialized marker refuse the whole directory, and no file changes. Warnings do not.
- A writer must finish any pending guarded swap or promotion before you rebuild clocks.
- It refuses a directory or table that uses a feature it can only read.
- A table whose clock is readable and above every revision on disk keeps it and prints `kept`.
- Any other table gets a clock 2^32 revisions above its highest revision on disk, or above the directory's version floor when that is higher, and prints `rebuilt`.
- The margin covers revisions given out but never written, such as relaxed-durability writes lost in a crash.
- A table whose marker is missing or invalid also gets a new one, and its line ends with `marker rewritten`.
- A clock is never lowered. If a rebuilt clock would not fit in 64 bits, the tool refuses with `chunk version clock exhausted` and no file changes. If the watch recovery record is what leaves no room, the clock moves to its last value and the table opens for reads.
- Before replacing a clock, it removes and syncs the affected secondary index manifests so the next writer rebuilds the runs. It writes the clock and then the initialized marker, each synced and replaced atomically.

The tool refuses a backup directory; restore the backup with `chunkdb_restore` first.
It exits with 0 after the rebuild, 1 when it refuses, and 2 for a wrong command line.
The tool must have permission to write the data directory; run it as the server's operating-system account.
