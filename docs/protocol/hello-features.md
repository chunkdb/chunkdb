# HELLO capabilities

The `features` array of the HELLO reply lists these names. Look a name up by value; the order of the array carries no meaning.

| Name | What the server supports |
| --- | --- |
| `area_copy` | [COPY and MOVE over selections](../reference/chunks/copy-area.md) |
| `area_paging`, `area_scale` | [LIMIT, AFTER and SCALE on area reads](area-paging.md) |
| `area_within` | [WITHIN on round areas and AFTER outside the area](area-paging.md) |
| `area_writes` | [Area writes and SET CHUNKS](area-writes.md) |
| `block_batches` | [GET BLOCKS with a point list and SET CHUNK BLOCKS](block-batches.md) |
| `block_selection` | [BLOCKS and WHERE selections](scan-chunks.md) |
| `block_value_lookup` | [Block lookups by value](secondary-indexes.md#block-lookups-by-value) |
| `channel_binding` | [Logins bound to their TLS connection](transport-and-greeting.md) |
| `connection_controls` | [SHOW CONNECTIONS, CANCEL and KILL CONNECTION](session-controls.md) |
| `explain` | [EXPLAIN](secondary-indexes.md#explain) |
| `failover` | [PROMOTE TABLE and replication roles](manual-promotion.md) |
| `feed_progress` | [`progress` pushes](watch-and-durable-slots.md) |
| `feed_transactions` | [`txn` and `txn_tables` in pushes](watch-and-durable-slots.md) |
| `lineage` | [Parent epoch and fork revision in `resync`](watch-and-durable-slots.md) |
| `messages` | [PUBLISH](messages.md) |
| `ordered_versions` | [Chunk versions ordered by commit within a table epoch](read-metadata.md) |
| `protocol_foundation` | [HELLO options and structured errors](transport-and-greeting.md) |
| `range_maps` | [CREATE RANGE MAP, SHOW RANGE MAP and SHOW CLUSTER](cluster.md) |
| `read_metadata` | [WITH VERSION and WITH SCHEMA](read-metadata.md) |
| `read_only_transactions` | [BEGIN READ ONLY](transactions.md) |
| `read_positions` | [AFTER and the option `positions`](read-positions.md) |
| `replication_apply` | [Follower tables and APPLY](watch-replication.md) |
| `replication_apply_group`, `replication_apply_tables` | [APPLY GROUP](../reference/feed/apply.md#apply-group) |
| `replication_apply_maintenance` | [`schema`, `collect` and `compact` pushes in APPLY](../reference/feed/apply.md#schema-collection-and-compaction) |
| `replication_watch` | [WATCH REPLICATION](watch-replication.md) |
| `request_ids` | [Request IDs and SHOW COMMIT](request-ids.md) |
| `returning` | [RETURNING](returning.md) |
| `scan_area` | [SCAN CHUNKS with AREA](scan-chunks.md) |
| `secondary_indexes` | [CREATE INDEX and DROP INDEX](secondary-indexes.md) |
| `slot_areas`, `slot_filters` | [Slot filters](watch-and-durable-slots.md#slot-filter-map) |
| `slot_members` | [WATCH SLOT MEMBER](slot-members.md) |
| `slot_partitions` | [Partitioned slots](../reference/feed/partitions.md#partitions) |
| `slot_takeover` | [TAKEOVER](slot-takeover.md) |
| `statement_timeout` | [Statement deadlines](deadlines.md) |
| `watch_area_replace` | [WATCH AREA](watch-and-durable-slots.md) |
| `watch_catalog` | [WATCH CATALOG](watch-catalog.md) |
| `watch_channel` | [CHANNEL filters](watch-and-durable-slots.md) |
| `write_tags` | [Write tags](write-tags.md) |

A name says that the server knows the feature. Some also need a [directory feature](../reference/tables/feature-activation.md), which SHOW STATUS lists. Members of a [replication group](replication-group.md) also send `quorum_failover` and [`sync_replication`](replication-group.md#synchronous-writes).
