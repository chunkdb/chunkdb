# Repair damaged chunks

CHECK TABLE finds damaged chunk files while the server keeps serving:

```text
CHECK TABLE world
```

It lists each damaged chunk with its coordinates, the damaged file and the `chunkdb_verify` code. It needs ADMIN on the table or MONITOR. See [CHECK TABLE](../reference/tables/check-table.md).

## Back up the rest

A damaged chunk refuses BACKUP TO. SKIP DAMAGED backs up the other chunks:

```text
BACKUP TO 'without-damage' SKIP DAMAGED
```

The reply's `skipped` list and the backup's completion record name each chunk left out, and `chunkdb_verify` reports each as warning `backup_chunk_skipped`. After a restore, rebuild consumer state for each table with skipped chunks. A watch receives `resync` for an AFTER position from that table's parent epoch, even at the exact backup cut. Tables with no skipped chunks follow the usual resume rules.

## Quarantine the chunk

For a damaged primary chunk in a standalone directory, stop the server and quarantine it:

```sh
chunkdb_admin --data-dir /var/lib/chunkdb quarantine --table world --chunk 3 -1
```

It moves the chunk's image and WAL into `tables/world/.chunkdb.quarantine/` with a record of them, so the table opens without the chunk. The chunk then reads as absent, or as its retained deletion, and takes new writes. Each healthy slot is marked to resync on its next watch without AFTER. Quarantine ends the current WAL archive chain, so take a new backup after the restarted server publishes its first seal.

Quarantine refuses:

- a chunk that passes the checks, unless you add `--force`;
- a chunk whose WAL a pending recovery needs, or whose deletion the coordinate inventory does not list yet. Restore the table from a backup instead;
- a directory with a pending swap or promotion. Start the writer to finish recovery, stop it and retry;
- a follower table and a managed replication directory, also with `--force`. For a follower, see [Resume or rebuild](../REPLICATION.md#resume-or-rebuild);
- a `shared_durability_log` table whose log holds writes the chunk's damaged WAL cannot take. Restore the table from a backup instead.

For a `shared_durability_log` table, quarantine first brings every WAL up to the shared log, as a start of the server does, and then empties the log.

If quarantine stops partway, run it again before starting the server. Until then `chunkdb_verify` warns `quarantine_interrupted`. If a saved file is missing or differs from its record, the rerun refuses to remove any remaining live files. A run after a finished one reports the chunk as already quarantined. The moved files stay for inspection. `chunkdb_verify` lists them as `chunk_quarantined`, and you delete the entry when you no longer need it.

## Restore the chunk

Restore the chunk offline under another table name.

```sh
chunkdb_restore --table world --as world_repair --area 3 -1 TO 3 -1 /backups/snapshot /var/lib/chunkdb
```

Start the server and set `CHUNKDB_URI` to its administrator URI. When the two tables have matching [schemas and schema versions](../protocol/chunk-form.md), copy the chunk with the [CLI](../reference/chunks/examples.md).

```sh
chunk-cli --uri "$CHUNKDB_URI" --out chunk.bin 'GET CHUNK 3 -1 FROM world_repair'
chunk-cli --uri "$CHUNKDB_URI" --in chunk.bin 'SET CHUNK 3 -1 IN world $1'
```

Then drop `world_repair`.

[Back up and restore data](../BACKUP.md)
