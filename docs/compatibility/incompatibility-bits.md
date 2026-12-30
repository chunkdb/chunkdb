# Incompatibility bits and rollback backups

The rollback backup is the one to keep if you may return to a binary that lacks the feature. See [Enable a feature](enable-a-feature.md).

| Bit mask | Feature | Scope and owned metadata | Rollback backup |
|---|---|---|---|
| `0x1` | `feed_slots` | Tables: slots, feed archive, writer identity and collection records. | Before the feature was enabled. |
| `0x2` | `migrations` | Directory: migration ledger and redo decisions. | Before the feature was enabled. |
| `0x4` | `table_lineage` | Tables: parent epoch, fork revision and the partial-restore marker. | Before the feature was enabled. |
| `0x8` | `slot_filters` | Tables: stable projection IDs and persisted filters. | Before the feature was enabled. |
| `0x10` | `feature_activation` | Directory: checked activation decisions. | Before the feature was enabled. |
| `0x20` | `chunk_model` | Directory and tables: dimensional geometry, both column domains, sectioned forms, and retained coordinate decisions. | None. Every directory and table requires this bit. |
| `0x40` | `commit_groups` | Directory and tables: the [commit owner scope and root](../storage-format/commit-group-owner.md), the transaction slot and the [retained request IDs](../storage-format/request-ids.md). | Before the feature was enabled. |
| `0x80` | `catalog_revision` | Directory: `chunkdb.catalog`, the catalog epoch and revision of WATCH CATALOG. | Before the feature was enabled. |
| `0x100` | `slot_partitions` | Directory and tables: partitioned slot records and per-partition positions (slot header flag `0x4`). | Before the feature was enabled. |
| `0x200` | `messages` | Directory and tables: MESSAGE WAL metadata of published messages. | Before the feature was enabled. |
| `0x400` | `write_tags` | Directory and tables: WRITE_TAG WAL metadata of tagged commits. | Before the feature was enabled. |
| `0x800` | `wal_archive` | Directory: continuous WAL archive chains. | Before the feature was enabled. |
| `0x1000` | `secondary_indexes` | Directory: index activation. Tables: index definitions and derived runs. | Before the feature was enabled. |
| `0x2000` | `catalog_apply` | Directory: `chunkdb.follow`, the upstream catalog position of APPLY CATALOG. | Before the feature was enabled. |
| `0x4000` | `wal_archive_time` | Directory: durable time floor for certified WAL archive bounds. | Before the feature was enabled. |
| `0x8000` | `quorum_failover` | Directory: sealed genesis decision, persisted replication membership, directory log and sealed genesis inventory. | Before publication of the checked feature activation decision. A binary without the feature refuses a surviving decision or manifest bit. |
| `0x10000` | `shared_durability_log` | Table: [shared redo segments and settled prefix](../storage-format/shared-durability-log.md). | Before the table manifest claims the feature. |
| `0x20000` | `range_parts` | Directory: [ranges of a cluster](../storage-format/ranges.md). Tables: the range of a part. | Before the feature was enabled. |
