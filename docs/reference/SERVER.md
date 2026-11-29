# PING, FLUSH WAL, SHOW METRICS, BACKUP TO, BACKUP STREAM, RESTORE TABLE, RELOAD TLS, SHOW CONNECTIONS, CANCEL, KILL CONNECTION

You check connectivity, make earlier writes durable, inspect metrics, copy the running server, restore one table from a backup, load a renewed TLS certificate, or list, cancel and close connections.

## Examples

```cql docs-check session=main
PING
FLUSH WAL
```

```output
PONG
OK
```

For a server-directory backup or online table restore, configure `--backup-dir`. A streamed backup needs a client that reads the backup reply and can be restored offline. See [Backup and restore](../BACKUP.md).
Use [SHOW TABLE STATS](CHUNKS.md#table-stats) for per-table block counts, storage usage, and transaction usage.
To inspect metrics:

```sh docs-check-shell
chunk-cli --uri "$CHUNKDB_URI" "SHOW METRICS" | sed -n '1,2p'
```

```output
# HELP chunkdb_commands_total Commands processed, by command class and outcome.
# TYPE chunkdb_commands_total counter
```

## Syntax

```text
PING
FLUSH WAL
SHOW METRICS
BACKUP TO 'destination' [SKIP DAMAGED]
BACKUP STREAM
RESTORE TABLE table FROM 'backup' [AS name]
RELOAD TLS
SHOW CONNECTIONS
CANCEL id
KILL CONNECTION id
```

## Arguments

- `destination`: an absent or empty relative directory under the configured backup directory.
- Use `/` separators; rooted paths, backslashes, `..` components, and symlinks below the resolved backup directory are refused.
- `backup`: a completed backup under the configured backup directory, with the same path rules.
- `table`: a table the backup holds; `name`: the new table, `table` when AS is omitted.
- `SKIP DAMAGED`: leave out each chunk whose image or WAL fails the `chunkdb_verify` checks instead of refusing the backup.
- `id` is the unsigned 64-bit identifier from SHOW CONNECTIONS or HELLO. It is scoped to the server process.

## Returns

- PING: `PONG`. A pipeline receives one reply per command in request order until the connection closes. Small replies, including block command replies, can arrive together. See [protocol framing](../PROTOCOL.md).
- FLUSH WAL: `OK` after every write acknowledged before its arrival is durable.
- A failed FLUSH WAL sync reports `OUTCOME_UNKNOWN stage=barrier_sync` and the affected table. Later barriers report the fence until RECOVER TABLE or a writer restart runs recovery. FLUSH WAL still attempts the other tables.
- SHOW METRICS: Prometheus text, obtained through an authenticated connection with MONITOR or ADMIN on all tables; [chunkdb_exporter](../EXPORTER.md) serves it to Prometheus over HTTP.
- `chunkdb_connections_rejected_total` counts refusals for invalid PROXY headers and the per-address handshake limit. `chunkdb_background_checkpoints_total` counts checkpoints completed by background maintenance.
- In SHOW METRICS, `chunkdb_open_wal_streams`, `chunkdb_wal_*`, `chunkdb_evictions_total`, `chunkdb_eviction_*`, `chunkdb_checkpoints_total`, `chunkdb_background_*`, `chunkdb_compressed_checkpoint_images_total`, `chunkdb_empty_chunk_gcs_total`, `chunkdb_unique_loaded_chunks_total`, `chunkdb_txn_history_*`, `chunkdb_table_fenced`, `chunkdb_slot_frontier_frozen` and the [expiry metrics](#notes) have a `table` label.
  When an exclusive statement holds a table or waits for its leases, when failed change feed cleanup has fenced it, or when it is being dropped, SHOW METRICS can emit its `chunkdb_table_fenced` sample and any applicable expiry samples without waiting for a lease.
- The [table stats](CHUNKS.md#table-stats) gauges also carry a `table` label. `chunkdb_txn_history_bytes` reports `history_bytes`. The other gauges use `chunkdb_table_` followed by `present_blocks`, `image_bytes`, `wal_bytes`, `archive_bytes`, `index_bytes`, `wal_archive_bytes`, `cache_bytes`, `feed_bytes` or `open_transactions`. The first scrape starts background collection of local file usage. The sampler pauses for 10 ms between batches of up to 256 entries and for one second between passes. Scrapes read completed samples from memory. File gauges can be absent before the first sample and after an unsuccessful sample. The continuous archive gauge uses the archiver's separate observations and is absent when archiving is disabled. On a read-only server the local sampler also checks for a new coordinate generation. The present-block gauge reports the last validated snapshot, whether produced by the sampler or by a statement, and is absent until one succeeds.
- `chunkdb_table_fenced` is 1 for each table that SHOW STATUS reports fenced or frozen, also one out of service, and 0 for each other table. `chunkdb_slot_frontier_frozen` is 1 for each table that SHOW STATUS reports frozen, one with a slot that is not lost whose store failed closed after a durability failure: slot passes stop and the slots' durable `revision` stays until RECOVER TABLE or a restart; it is 0 for each other table that is serving. The [metric names](../EXPORTER.md#metrics) are fixed for 2.x.
- BACKUP TO returns `tables`, `files`, `bytes`, and `cuts`, in that order. The first three fields are counts. Each entry of `cuts` contains `table`, `epoch`, and `revision`. SKIP DAMAGED appends `skipped`, with one entry per omitted chunk containing `table`, `chunk` coordinates, damaged `file`, `code`, and `detail`.
- BACKUP STREAM sends the complete backup over the connection. See [backup stream framing](../PROTOCOL.md#backup-stream).
- RESTORE TABLE: the new `table`, its `epoch`, its `parent_epoch` and `fork_revision` (the backed-up epoch and cut), and the `files` and `bytes` copied.
- RELOAD TLS: `OK` once connections that start from then on use the certificate and key read again from the `--tls-cert` and `--tls-key` files.
- SHOW CONNECTIONS: an array of maps with `id`, `user`, `peer`, `state`, `statement`, and `progress`.
- CANCEL: `{cancelled: bool}`, indicating whether cancellation was accepted before the target statement's decision boundary.
- KILL CONNECTION: `{killed: bool}`, indicating whether closure was requested for the target connection. An accepted self-kill includes `reason: "self_kill"`.

## Errors

| Error | When | What to do |
| --- | --- | --- |
| PERMISSION_DENIED | FLUSH WAL requires a WRITE grant or higher. SHOW METRICS requires MONITOR or ADMIN on `*`. RELOAD TLS requires ADMIN on `*`. Both backup forms require BACKUP or MANAGES USERS. RESTORE TABLE requires MANAGES USERS, ADMIN on `*`, or both BACKUP and ADMIN on the destination name. | Check `right` and `table`, then request access. |
| TABLE_EXISTS | RESTORE TABLE names a table that exists. | Restore under another name with AS. |
| BUSY | Another backup is running. | Wait for it to finish. |
| INVALID_ARGUMENT | Backup configuration, destination or source is invalid, the backup has no such table, or its features or stored options differ from what this server serves. | Follow [Backup and restore](../BACKUP.md). |
| INVALID_ARGUMENT | You run FLUSH WAL, BACKUP or RESTORE TABLE on a server started with `--read-only`. | Run it on a server started without `--read-only`. |
| INVALID_ARGUMENT | RELOAD TLS runs on a server without a `chunks://` listener. | Start a TLS listener first. |
| INTERNAL | RELOAD TLS cannot load the certificate and key. | Fix the files. The previous certificate stays in use. |
| INTERNAL | Required persistence or copying fails, a backed-up chunk is damaged, a restore source is incomplete, damaged or changed, or the server stops a restore before publication. | Check the error and [Durability](../DURABILITY_CONTRACT.md). For a damaged chunk, see [Repair damaged chunks](../BACKUP.md#repair-damaged-chunks). |
| OUTCOME_UNKNOWN stage=publication_guard_reinstatement | BACKUP TO could not confirm the destination's publication state. | Inspect and verify the destination before retrying. |
| INVALID_ARGUMENT | RESTORE TABLE names a missing backup. | Check the backup name relative to `--backup-dir`. |
| DISK_FULL | A backup or restore copy or a backup staging-file replacement runs out of filesystem space. | Check the server error log for the path and free space before retrying. Remove an incomplete backup destination before using its name again. |

PERMISSION_DENIED includes the required `right` and its `table` scope. See [protocol errors](../PROTOCOL.md#errors-and-uris) and [connection-closing replies](../PROTOCOL.md#connection-closing-replies).

## Notes

There is no native HTTP metrics endpoint.
The expiry metrics have a `table` label and appear for each serving primary table with an `expire_column` ([Expiry](TABLES.md#expiry)) and each fenced primary table whose last serving configuration had one.
`chunkdb_expiry_lag_seconds` is the time since the start of the table's last completed expiry sweep: every block whose time was at or before that start has been deleted, unless a write set that time after the sweep passed its chunk.
Until a sweep completes, it counts from when expiry started on the table: the server start, the `expire_column` change, or the RENAME TO, SWAP TABLES, RESTORE TABLE or RECOVER TABLE that serves it.
`chunkdb_expired_blocks_total` counts the blocks expiry deleted and `chunkdb_expiry_failed_passes_total` its passes that failed, which the log names; both start at zero then too.
A read-only server runs no expiry and reports none of these metrics.
A multi-table backup captures each table's revision at one common cut. Ordinary writes can resume before the files are copied.
It includes users and rights, so protect it as sensitive data.
RESTORE TABLE never replaces a table; use SWAP TABLES from [Tables](TABLES.md) to put the restored table under the live name.
CANCEL, KILL CONNECTION or a statement timeout stops RESTORE TABLE only before it publishes the table, and nothing is restored.
While RESTORE TABLE copies the backup, SHOW CONNECTIONS shows its `progress`: `files_done` of `files_total` and `bytes_done` of `bytes_total` copied; after the copy it stays at the totals while the table is checked and published.
`progress` is null while the restore checks the backup before the copy and once the statement completes, also after a failure.

When both revision bookkeeping records are missing, a writer refuses directories with chunk artifacts, a capped startup inventory, or an unavailable inventory.
Restore a consistent backup or reinitialize the whole store; a refused writer does not publish replacement revision records.
Read-only inspection remains available with an unknown completed revision; see [Durability](../DURABILITY_CONTRACT.md#failures).

RELOAD TLS replaces the certificate for new connections only; open connections keep their session.
Replace the certificate and key files first, then run it; SIGHUP does the same on Linux and macOS.

Connection identifiers are exact unsigned integers scoped to the server process.
A user may list and control connections of the same live user incarnation; ADMIN on `*` permits access to all connections, and MONITOR lists all connections without controlling them.
Dropping and recreating a user does not grant the replacement user access to the previous user's connections.
An empty user or statement is null in SHOW CONNECTIONS, and `statement` contains only the statement verb.
`progress` reports work while RESTORE TABLE is copying or awaiting publication, BACKUP STREAM is sending its file inventory and contents, CHECK TABLE is checking chunks, or CREATE INDEX is building an index.
CHECK TABLE reports chunks as files.
CREATE INDEX adds `chunks_done` and `chunks_total` to the progress map and sets the file and byte counters to zero.
At other times `progress` is null.
A listing that exceeds 1048576 encoded bytes returns `OUT_OF_RANGE reason=response_limit` without a partial listing. `BUSY reason=reply_budget` indicates that the listing output reserve is occupied.
Missing, unauthorized, idle, self, and decision-entered targets return `cancelled: false`. Missing or unauthorized KILL CONNECTION targets return `killed: false`.
Killing a connection preserves the real outcome of a statement that already entered its decision boundary.
When KILL wins before the decision on a queued or running statement, the target can receive `CANCELLED reason=connection_killed applied=false` before closing. See [connection-closing replies](../PROTOCOL.md#connection-closing-replies).
Self-KILL returns its reply before closing the connection.
These statements also run inside an open or aborted transaction and on a read-only server.

## Limits

Both backup forms require BACKUP or MANAGES USERS, the single-process writer lock and a session outside a transaction. BACKUP TO also requires a configured backup directory.
BACKUP STREAM uses a private copy in the data directory and keeps the backup guard until transfer ends. It reports files and file bytes sent in SHOW CONNECTIONS. CANCEL, KILL CONNECTION, a statement timeout or disconnection can stop it. Each buffer gets a socket write deadline when it is ready to send. An interrupted reply closes the connection.
See [Backup and restore](../BACKUP.md) for space requirements.

## Offline restore with a WAL archive

```text
chunkdb_restore <backup-directory> <data-dir> --archive <path> --seal-ms <capture-ms>
chunkdb_restore <backup-directory> <data-dir> --archive <path> --until-revision <revision> [--table <table>]
chunkdb_restore <backup-directory> <data-dir> --archive <path> --until-time <unix-ms> [--table <table>]
```

Use an anchored `BACKUP TO` directory, the local archive path and a separate destination. Choose one restore point.

- `--seal-ms` takes the capture time in the seal filename, in Unix milliseconds, and restores each table sealed in that record. It accepts format-3 and newer archives and checks the selected seal's retained deletion floor where recorded.
- `--until-revision` takes an unsigned decimal table revision and requires a format-4 or newer archive anchor. It restores one table up to and including that revision. The available range starts at the backup cut and ends at the last compatible sealed revision before any increase in the retained deletion floor or regression of a follower's sealed revision.
- `--until-time` takes unsigned decimal UTC Unix milliseconds and requires a backup taken after a format-5 seal. It restores the catalog from the newest seal captured at or before the requested time. For each selected table it restores the revision prefix before the first commit stamped later than the requested time in the WAL. The request itself is inclusive. Every selected table must have a compatible seal that certifies a strictly later time bound. If the replay requires a newer schema than the catalog cut, the archive must contain a seal with that exact schema at or before the certifying seal. Out-of-range errors show the available inclusive time ranges. Table transactions stay whole.
- `--table` selects the name in the backup for `--until-revision` and is required when that backup has more than one table. The first seal covering the requested revision determines the restored name. With `--until-time`, `--table` selects one table by its name in the chosen catalog seal. Omit it to restore the whole catalog. A follower has no time bounds.

Archive restore refuses `--as`, `--area` and `--allow-split`. For the backup, verification and retry commands, see [Incremental backup and point-in-time restore by revision](../BACKUP.md#incremental-backup-and-point-in-time-restore-by-revision) and [Restore an incremental backup by commit time](../BACKUP.md#restore-an-incremental-backup-by-commit-time).
