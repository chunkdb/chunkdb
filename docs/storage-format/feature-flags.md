# Feature flags and manifests

Manifests, images, and WAL headers carry three `u32` feature sets: `incompat`, `ro_compat`, and `compat`.
Unknown `incompat` bits refuse opening; unknown `ro_compat` bits permit only read-only opening; unknown `compat` bits may be ignored.
The server opens read-write and therefore refuses either of the first two unknown sets; with `--read-only` it refuses only unknown `incompat` bits.

| Bit mask | Feature | Scope and owned metadata |
|---|---|---|
| `0x1` | `feed_slots` | Tables use durable feed slots, USER WAL metadata, and collection-frame flags. The bit remains set after slot removal. |
| `0x2` | `migrations` | Directory enables named migrations. |
| `0x4` | `table_lineage` | Tables record the immediate restore parent epoch and completed fork revision. |
| `0x8` | `slot_filters` | Tables record stable projection IDs and slot filters. |
| `0x10` | `feature_activation` | Directory records checked feature activation decisions. |
| `0x20` | `chunk_model` | Directory and tables own dimensional geometry, both column domains, sectioned forms, and retained coordinate decisions. |
| `0x40` | `commit_groups` | Directory and tables require checked owner records and own GROUP and TXN WAL TLVs. Cross-table commits and request IDs use the [directory decision](transaction-intents.md#cross-table-decisions). Owners stay INACTIVE. |
| `0x80` | `catalog_revision` | Directory owns `chunkdb.catalog`. A build without it would change the catalog without recording a revision, so it must refuse the directory. |
| `0x100` | `slot_partitions` | Directory and tables own the partition format of `chunkdb.slots`. |
| `0x200` | `messages` | Directory and tables own MESSAGE WAL TLVs. |
| `0x400` | `write_tags` | Directory and tables own WRITE_TAG WAL TLVs. |
| `0x800` | `wal_archive` | Directory owns continuous WAL archive chains. Archiving must be enabled explicitly. |
| `0x1000` | `secondary_indexes` | Directory records explicit index activation. Tables with index definitions record option 17 or 18. |
| `0x2000` | `catalog_apply` | Directory owns `chunkdb.follow`, the durable upstream position for APPLY CATALOG. |
| `0x4000` | `wal_archive_time` | Directory owns the durable time floor for certified WAL archive bounds. |
| `0x8000` | `quorum_failover` | Directory owns managed genesis, membership, the checked log and the sealed genesis inventory. The creation of a replication group activates it and fences standalone mutations. |
| `0x10000` | `shared_durability_log` | A synced primary table owns its [shared durability log](shared-durability-log.md). The log is prepared before the table manifest claims the feature. |
| `0x20000` | `range_parts` | Directory owns `chunkdb.ranges` and the log entries that change it. Tables that are [parts of a sharded table](ranges.md#parts) record option 19. |

`commit_groups` also requires an immutable manifest owner scope and the checked canonical `chunkdb.groups.owner`. A missing claimed owner is damage.
The reader requires the envelope tags specified for each file type in this reference.

New directories enable every registered baseline feature before serving requests.
A directory adds bits through explicit `ENABLE FEATURE` or by starting a writer that archives its WAL or that enters a replication group. Slot creation and migrations never enable missing bits.
In a replication group `ENABLE FEATURE` is a [log entry](replication-log.md#definition-entries). Each member sets the bits of its tables first and those of its directory last.
The `quorum_failover` bit is reserved for checked activation when a replication group is created. An online `ENABLE FEATURE 'quorum_failover'` on a standalone writer returns `INVALID_ARGUMENT reason=startup_required`.
`range_parts` exists only in a replication group. A standalone writer refuses to enable it, and a standalone server refuses a directory that has ranges.
An image's or WAL header's features must be a subset of its table manifest's features.
Unknown option, image-section, WAL-TLV, or WAL-record types may be skipped only when an enclosing feature set has an unknown bit.
WAL parsing also considers the manifest’s features.

Skipping still validates bounds and checksums; unknown section/frame flag bits are invalid.
A `compat` extension can be discarded by a writer that does not understand it.

See [Data-directory manifest](data-directory-manifest.md), [Table manifest](table-manifest.md), and [Feature activation decision](feature-activation.md).
