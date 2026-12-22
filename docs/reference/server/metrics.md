# SHOW METRICS

SHOW METRICS returns Prometheus text and requires MONITOR or ADMIN on `*`. The server has no HTTP endpoint. [chunkdb_exporter](../../EXPORTER.md) serves the text over HTTP, and its page [lists every metric](../../EXPORTER.md#metrics).

## Notes

`chunkdb_connections_rejected_total` counts refusals for invalid PROXY headers and the per-address handshake limit. `chunkdb_background_checkpoints_total` counts checkpoints completed by background maintenance.

### Table health

Table metrics have a `table` label.

- `chunkdb_table_fenced` is 1 for each table that SHOW STATUS reports fenced or frozen, also one out of service, and 0 for each other table.
- `chunkdb_slot_frontier_frozen` is 1 for each table that SHOW STATUS reports frozen: it has a slot that is not lost, and its store failed closed after a durability failure. Slot passes stop and the slots' durable `revision` stays until RECOVER TABLE or a restart. It is 0 for each other table that is serving.

When a table cannot be read because a statement holds it exclusively, it is being dropped or its feed cleanup failed, SHOW METRICS still emits its `chunkdb_table_fenced` sample and any expiry samples.

### Table size

The [table stats](../chunks/table-stats.md#table-stats) gauges are `chunkdb_table_` followed by `present_blocks`, `image_bytes`, `wal_bytes`, `archive_bytes`, `index_bytes`, `wal_archive_bytes`, `cache_bytes`, `feed_bytes` or `open_transactions`. `chunkdb_txn_history_bytes` reports `history_bytes`.

The first scrape starts background collection of local file usage. The sampler pauses for 10 ms between batches of up to 256 entries and for one second between passes. Scrapes read completed samples from memory. File gauges can be absent before the first sample and after an unsuccessful one. `chunkdb_table_wal_archive_bytes` is absent when archiving is disabled.

On a read-only server the present-block gauge reports the last validated count and is absent until one succeeds.

### Expiry

The expiry metrics appear for each serving primary table with an [`expire_column`](../tables/expiry.md#expiry) and each fenced primary table whose last serving configuration had one. A read-only server runs no expiry and reports none of them.

- `chunkdb_expiry_lag_seconds` is the time since the start of the table's last completed expiry sweep. Every block whose time was at or before that start has been deleted, unless a write set that time after the sweep passed its chunk. Until a sweep completes, it counts from when expiry started on the table: the server start, the `expire_column` change, or the RENAME TO, SWAP TABLES, RESTORE TABLE or RECOVER TABLE that serves it.
- `chunkdb_expired_blocks_total` counts the blocks expiry deleted.
- `chunkdb_expiry_failed_passes_total` counts the passes that failed, which the log names. Both counters start at zero when expiry starts.

[Server reference index](../SERVER.md)
