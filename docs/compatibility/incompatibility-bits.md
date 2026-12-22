# Incompatibility bits and rollback backups

<!-- Next free incompatibility bit is 0x20000. -->

| Bit mask | Feature | Scope and owned metadata | Rollback backup |
|---|---|---|---|
| `0x1` | `feed_slots` | Tables: slots, feed archive, writer identity and collection records. | Before the feature was enabled. |
| `0x2` | `migrations` | Directory: migration ledger and redo decisions. | Before the feature was enabled. |
| `0x4` | `table_lineage` | Tables: parent epoch, fork revision and the partial-restore marker. | Before the feature was enabled for a binary without lineage support. A binary that lacks the partial-restore marker needs a backup from before the marked area restore. |
| `0x8` | `slot_filters` | Tables: stable projection IDs and persisted filters. | Before the feature was enabled for a binary without `slot_filters`, or before slots using multi-area or channel filters were created for a binary that lacks support for those filters. |
| `0x10` | `feature_activation` | Directory: checked activation decisions. | Before the feature was enabled. |
| `0x20` | `chunk_model` | Directory and tables: dimensional geometry, both column domains, sectioned forms, and retained coordinate decisions. | A reader must support bit `0x20` to open the current layout. |
| `0x40` | `commit_groups` | Directory and tables: the commit owner scope and its canonical owner root, created INACTIVE, the transaction slot and the [retained request IDs](../storage-format/request-ids.md). | Before the feature was enabled. |
| `0x80` | `catalog_revision` | Directory: `chunkdb.catalog`, the catalog epoch and revision of WATCH CATALOG. | Before the feature was enabled. |
| `0x100` | `slot_partitions` | Directory and tables: partitioned slot records and per-partition positions (slot header flag `0x4`). | Before the feature was enabled. |
| `0x200` | `messages` | Directory and tables: MESSAGE WAL metadata of published messages. | Before the feature was enabled. |
| `0x400` | `write_tags` | Directory and tables: WRITE_TAG WAL metadata of tagged commits. | Before the feature was enabled. |
| `0x800` | `wal_archive` | Directory: continuous WAL archive chains. | Before the feature was enabled. |
| `0x1000` | `secondary_indexes` | Directory: index activation. Tables: index definitions and derived runs. | Before the feature was enabled. |
| `0x2000` | `catalog_apply` | Directory: `chunkdb.follow`, the upstream catalog position of APPLY CATALOG. | Before the feature was enabled. |
| `0x4000` | `wal_archive_time` | Directory: durable time floor for certified WAL archive bounds. | Before the feature was enabled. |
| `0x8000` | `quorum_failover` | Directory: sealed genesis decision, persisted replication membership, directory log and sealed genesis inventory. | A binary without `quorum_failover` needs a backup from before publication of the checked feature activation decision. It refuses a surviving decision or manifest bit. A binary that supports only the previous membership or log format needs a backup from before the format upgrade. |
| `0x10000` | `shared_durability_log` | Table: [shared redo segments and settled prefix](../storage-format/shared-durability-log.md). A single-segment implementation refuses rotated logs. A version 2 reader refuses a required version 3 segment or a version 3 successor at its final name. | Before the table manifest claims the feature for a binary that lacks shared durability. A binary with version 2 support can use a materialized directory backup with supported table features. |
