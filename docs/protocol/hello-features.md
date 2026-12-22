# HELLO capabilities

The HELLO reply advertises the following capabilities.

- `area_paging`
- `area_scale`
- `area_writes`
- `block_batches`
- `block_selection`
- `channel_binding`
- `connection_controls`
- `failover`
- `feed_progress`
- [`feed_transactions`](watch-and-durable-slots.md)
- `lineage`
- `messages`
- `ordered_versions`
- `protocol_foundation`
- `read_metadata`
- `read_only_transactions`
- `replication_apply`
- [`replication_apply_group`](../reference/feed/apply.md#apply-group)
- [`replication_apply_maintenance`](../reference/feed/apply.md#schema-collection-and-compaction)
- [`replication_apply_tables`](../reference/feed/apply.md#apply-group)
- `replication_watch`
- `returning`
- `scan_area`
- `secondary_indexes`
- `slot_areas`
- `slot_filters`
- `slot_members`
- `slot_partitions`
- `slot_takeover`
- `statement_timeout`
- `watch_area_replace`
- `watch_catalog`
- `watch_channel`
- `request_ids`
- `write_tags`
- `block_value_lookup`

Managed directories also advertise `quorum_failover` and include a group map in `replication`. A directory with synchronous writes adds `sync_replication`. [Replication group protocol](replication-group.md)
