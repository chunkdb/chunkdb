# SHOW METRICS

- SHOW METRICS: Prometheus text, obtained through an authenticated connection with MONITOR or ADMIN on all tables; [chunkdb_exporter](../../EXPORTER.md) serves it to Prometheus over HTTP.
- `chunkdb_connections_rejected_total` counts refusals for invalid PROXY headers and the per-address handshake limit. `chunkdb_background_checkpoints_total` counts checkpoints completed by background maintenance.
- In SHOW METRICS, `chunkdb_open_wal_streams`, `chunkdb_wal_*`, `chunkdb_evictions_total`, `chunkdb_eviction_*`, `chunkdb_checkpoints_total`, `chunkdb_background_*`, `chunkdb_compressed_checkpoint_images_total`, `chunkdb_empty_chunk_gcs_total`, `chunkdb_unique_loaded_chunks_total`, `chunkdb_txn_history_*`, `chunkdb_table_fenced`, `chunkdb_slot_frontier_frozen` and the [expiry metrics](#notes) have a `table` label.
  When an exclusive statement holds a table or waits for its leases, when failed change feed cleanup has fenced it, or when it is being dropped, SHOW METRICS can emit its `chunkdb_table_fenced` sample and any applicable expiry samples without waiting for a lease.
- The [table stats](../chunks/table-stats.md#table-stats) gauges also carry a `table` label. `chunkdb_txn_history_bytes` reports `history_bytes`. The other gauges use `chunkdb_table_` followed by `present_blocks`, `image_bytes`, `wal_bytes`, `archive_bytes`, `index_bytes`, `wal_archive_bytes`, `cache_bytes`, `feed_bytes` or `open_transactions`. The first scrape starts background collection of local file usage. The sampler pauses for 10 ms between batches of up to 256 entries and for one second between passes. Scrapes read completed samples from memory. File gauges can be absent before the first sample and after an unsuccessful sample. The continuous archive gauge uses the archiver's separate observations and is absent when archiving is disabled. On a read-only server the local sampler also checks for a new coordinate generation. The present-block gauge reports the last validated snapshot, whether produced by the sampler or by a statement, and is absent until one succeeds.
- `chunkdb_table_fenced` is 1 for each table that SHOW STATUS reports fenced or frozen, also one out of service, and 0 for each other table. `chunkdb_slot_frontier_frozen` is 1 for each table that SHOW STATUS reports frozen, one with a slot that is not lost whose store failed closed after a durability failure: slot passes stop and the slots' durable `revision` stays until RECOVER TABLE or a restart; it is 0 for each other table that is serving. The [metric names](../../EXPORTER.md#metrics) are fixed for 2.x.

## Notes

There is no native HTTP metrics endpoint.
The expiry metrics have a `table` label and appear for each serving primary table with an `expire_column` ([Expiry](../tables/expiry.md#expiry)) and each fenced primary table whose last serving configuration had one.
`chunkdb_expiry_lag_seconds` is the time since the start of the table's last completed expiry sweep: every block whose time was at or before that start has been deleted, unless a write set that time after the sweep passed its chunk.
Until a sweep completes, it counts from when expiry started on the table: the server start, the `expire_column` change, or the RENAME TO, SWAP TABLES, RESTORE TABLE or RECOVER TABLE that serves it.
`chunkdb_expired_blocks_total` counts the blocks expiry deleted and `chunkdb_expiry_failed_passes_total` its passes that failed, which the log names; both start at zero then too.
A read-only server runs no expiry and reports none of these metrics.

[Server reference index](../SERVER.md)
