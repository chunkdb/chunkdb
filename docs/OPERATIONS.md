# Operate a chunkdb 2.0 server

## Start and secure the server

Run one writer per data directory on a local filesystem. For a fresh directory, create a private password file and start the server on loopback:

```sh
(umask 077; printf '%s\n' 'replace-with-a-private-password' > admin.password)
chunkdb_server --data-dir ./data --backup-dir ./backups --admin-user admin --admin-password-file ./admin.password
```

The default address is `127.0.0.1:4242` and authentication is SCRAM. The first administrator has MANAGES USERS and ADMIN on `*`. Later starts use the saved users. Set `--listen-uri chunks://host:4242/`, `--tls-cert` and `--tls-key` for TLS. The server takes renewed files [by itself](server/tls-and-proxy.md#renew-the-certificate). See [Server flags](SERVER_FLAGS.md) for connection timeouts, worker limits, read-only service and logging.

Use a separate login for each service. ADMIN includes WRITE and READ, and grants apply to table names, including matching prefixes and the wildcard `*`. MONITOR, BACKUP and REPLICATION are separate server rights. Create a private `monitor.password` file and set `CHUNKDB_URI` to your administrator's connection URI, for example `chunk://admin@127.0.0.1:4242/`. The CLI prompts for the administrator's password when needed. See [Users and rights](USERS.md) for password rotation, channel binding and the full rights table.

```sh
chunk-cli --uri "$CHUNKDB_URI" --new-password-file monitor.password "CREATE USER monitor PASSWORD"
chunk-cli --uri "$CHUNKDB_URI" "GRANT MONITOR ON * TO monitor"
```

## Choose write durability

`--durability` sets the default for new tables. When you supply `fsync-wal` or `fsync-checkpoint` at startup, every existing table must store that mode. Omit the flag, or supply `relaxed`, to use different persisted modes on different tables. With the default `relaxed`, a process crash can lose acknowledged changes still in memory, and power loss can also lose unsynced changes. With `fsync-wal` or `fsync-checkpoint`, a successful ordinary write survives both if the filesystem and device honor sync. Transaction COMMIT is durable in every mode. A successful FLUSH WAL makes earlier acknowledged changes durable across tables and requires WRITE or higher in at least one grant. See the [durability contract](durability/write-acknowledgements.md) for the exact boundaries.

```cql docs-check
CREATE TABLE world (kind u8) CHUNK 2 x 2 WITH durability_mode = 'fsync-wal'
SET BLOCK 0 0 IN world kind = 1
FLUSH WAL
```

```output
OK
1
OK
```

## Back up and restore

With BACKUP or MANAGES USERS, run `BACKUP TO 'snapshot'` to copy the catalog and data into `snapshot` under the server's `--backup-dir`. The destination must be absent or empty. Use a safe relative path outside the live data directory. Each table has its own recorded revision at a common backup cut. The server pauses table admission for a multi-table capture, then writes can continue while files are linked and copied. Both backup forms need a writable server.

`BACKUP STREAM` works without `--backup-dir`. Download it with the Go client's `BackupStream` or `chunk-cli --uri "$CHUNKDB_URI" backup --stream snapshot.ckst`. See [Download a backup](BACKUP.md#download-a-backup).

Verify and restore a directory backup offline, into an absent or empty destination outside the source. Stop any writer that uses the destination. A full restore retains users, grants and completed migrations, and gives the tables new epochs. For a stream backup, pass the saved `snapshot.ckst` in place of the source directory. Allow space for unpacking and restoring the stream.

```sh
chunk-cli --uri "$CHUNKDB_URI" "BACKUP TO 'snapshot'"
chunkdb_verify --data-dir ./backups/snapshot
chunkdb_restore ./backups/snapshot ./restored
```

For a running server, restore a backed-up table under an unused name. RESTORE TABLE uses a directory backup under `--backup-dir`. The backed-up table needs `table_lineage` and options allowed by the server. Check the [destination's feature requirements](backup/one-table.md#into-a-running-server). RESTORE TABLE needs MANAGES USERS, ADMIN on `*`, or BACKUP plus ADMIN on the destination. SWAP needs ADMIN on both tables. Run the swap after checking the restored table. It exchanges the names while grants stay with the names, and keeps the replaced data under `world_restored`.

```cql
RESTORE TABLE world FROM 'snapshot' AS world_restored
SWAP TABLES world, world_restored
```

To rename a table without replacing another one, run `ALTER TABLE world RENAME TO world_live` with ADMIN on both names. Exact grants move with the table. Prefix and wildcard grants continue matching names. Read fresh chunk versions after restore, swap or rename before conditional writes. If backup publication is uncertain, verify the destination before using it. If online restore fences its new name, check DESCRIBE before retrying. See [Backup and restore](BACKUP.md) for path rules, lineage, offline table and area restore, and [point-in-time restore](backup/point-in-time.md) from the WAL archive.

## Apply schema and grant migrations

Use MIGRATE outside a transaction for a named change. Save the exact statement text with its name. The first success returns `applied`, and the same name and text return `skipped` on repeat. Reusing the name with other text returns MIGRATION_MISMATCH. Each step needs its underlying rights. If the outcome is unknown, restart the writer to finish recovery and retry the same name and text. In a replication group retry them on the current leader without a restart. See [Migration statements](reference/migrations/migrate.md).

```cql docs-check
MIGRATE 'world_add_label' ALTER TABLE world ADD COLUMN label text(16) NULL
MIGRATE 'world_add_label' ALTER TABLE world ADD COLUMN label text(16) NULL
SHOW MIGRATIONS
```

```output
applied
skipped
1)
  name = world_add_label
  applied_ms = <time-ms>
  user = admin
  statement = ALTER TABLE world ADD COLUMN label text(16) NULL
  outcome = applied
  steps = [ALTER TABLE world ADD COLUMN label text(16) NULL]
```

## Check status and size budgets

Use [SHOW STATUS](reference/tables/show-status.md) for features, table health and WAL archiving, SHOW METRICS for counters and gauges, and SHOW CONNECTIONS for active requests. Its `progress` field reports files and bytes during BACKUP STREAM transfer and from RESTORE TABLE copying through publication. CHECK TABLE reports chunks checked and CREATE INDEX reports chunks processed. For BACKUP TO, `progress` is null. MONITOR can read these listings across the server. If you archive the WAL, watch `archive.error`, `archive.last_seal_ms` and `archive.staged_bytes` in SHOW STATUS. Run [chunkdb_exporter](EXPORTER.md) for an HTTP metrics endpoint. [Monitor a server or a replication group](MONITORING.md) has dashboards, alerts and health checks.

| Resource | Settings and what to watch for |
| --- | --- |
| Loaded chunks | `--max-loaded-chunks` and `--cache-max-bytes` trigger eviction. Cache bytes are estimated at load and checkpoint, and active chunks can keep use above the target. |
| Transaction memory | `--txn-max-bytes` and `--txn-total-bytes` bound snapshot bookkeeping, private chunk state, and block observations, edits and commit staging. `--txn-history-bytes` and `--txn-history-total-bytes` bound retained earlier chunk states. History pressure can cancel old transactions. |
| Feed | `feed_buffer_bytes` per table and `--feed-total-bytes` across tables bound live feed history. `slot_max_bytes` caps retained history per slot. Watch for resync and SLOT_LOST. |
| Query replies | `--max-area-chunks` bounds visited chunk cells and `--max-area-response-bytes` bounds area, block-page, aggregate and RETURNING replies. Use smaller pages on a limit error. |
| Disk space | `--min-free-disk-bytes` and table `max_disk_bytes` use periodic samples. Affected writes return DISK_FULL before mutation when a sampled limit is reached. Keep space for backups, checkpoints and WAL repair. |

For follower setup, lag checks, promotion and rebuild, see [Operate a follower table](REPLICATION.md).

## Recover a fenced table

A member of a [replication group](REPLICATION_GROUP.md) refuses RECOVER TABLE. Address the reported cause and restart the member instead. The rest of this section is about standalone servers.

Run SHOW STATUS and `DESCRIBE world` to find the affected table and reason. Monitor `chunkdb_table_fenced` and `chunkdb_slot_frontier_frozen`. A frozen frontier means a durability fence has stopped slot advancement. Some fences leave coherent reads available. Check the server log and address the reported cause before running `RECOVER TABLE world` with table ADMIN on the writer. A failed recovery leaves the table fenced. Reconnect affected watches from their saved positions.

For an uncertain SWAP or a RENAME without grant changes, inspect and recover any fenced names or restart the writer. If a failed RENAME or DROP leaves grant recovery pending, restart the writer before retrying or reusing either name. Recovery follows the directory move and applies the matching grants. After a failed RENAME, check both names with DESCRIBE once recovery completes. Pending migration and feature-activation decisions also need a writer restart.

For missing or damaged artifacts, use [chunkdb_verify](BACKUP.md#2-verify-and-restore) and restore from a verified copy. CHECK TABLE lists damaged chunks on a serving table with table ADMIN or MONITOR. See [Repair damaged chunks](backup/damaged-chunks.md) to back up the unaffected chunks and set a damaged one aside.
