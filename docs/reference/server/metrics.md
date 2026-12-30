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

### Replication group

Every member of a replication group has these metrics, and a standalone server has none. They come from the same look at the member as [SHOW REPLICATION GROUP](replication-group.md#inspect-membership), read no file and wait for no other member. A field and its metric have the same name after `chunkdb_group_`, or after `chunkdb_group_member_` for a map in `progress`. The fields of `copy` begin with `copy_` there. Fences and other booleans are 0 or 1.

- `chunkdb_group_info` is always 1. Join it to the other metrics by `instance` to get the group and the member.
- `chunkdb_group_role` has one sample for each role, 1 for the present one.
- `chunkdb_group_writes_fenced` is 0 only on a leader that takes application writes now. The sum of `1 - chunkdb_group_writes_fenced` over a group is 1 in good health. It is 0 while nobody takes writes.
- `chunkdb_group_failures_tolerated` is on the leader alone. At 0, the loss of one more voter stops the writes.
- `chunkdb_group_leader_changes_total` counts the leaders in a new term that this member followed or became since its start, without the first one. The same member can lead again.
- `chunkdb_group_undecided_writes` is the number of writes in the log of this leader that no quorum has decided yet. Writes that are decided and not applied do not count. A busy leader always has some. It is a problem when `chunkdb_group_commit_index` stands still meanwhile.
- `chunkdb_group_member_lag_entries` is the number of committed entries that the tables of the member lacked in its last answer to the leader. It counts log entries, not time. There is no sample until the member has reported an applied entry in the present term. The number grows for a member that is away. It also grows while a member changes a whole table or scans one for an index, because later entries count only after the end of that change. It then falls at once.
- `chunkdb_group_snapshot_needed` is 1 while this member needs a copy of the leader's directory. `chunkdb_group_snapshot_transfers_total` counts the copies that it installed and the tries that failed since its start. It tries again by itself.
- `chunkdb_group_copy_bytes`, `chunkdb_group_copy_total_bytes`, `chunkdb_group_copy_files`, `chunkdb_group_copy_total_files` and `chunkdb_group_copy_failed_tries` are the [progress of the copy](../../protocol/replication-group.md#progress-of-a-copy) that this member takes now, and `chunkdb_group_copy_idle_seconds` is its `idle_ms` in full seconds. They have no sample without a copy. A member with the role `joining` answers no SHOW METRICS, so read the same numbers with `chunkdb_group_member_copy_` in front on the leader.

- `chunkdb_group_durable_index` and `chunkdb_group_applied_durable_index` have no sample on a fenced member.

SHOW METRICS waits while a member switches to a copy, so a scrape can fail then.

[Server reference index](../SERVER.md)
