# Storage format

This reference describes the files chunkdb 2.0 writes and reads. Format tags identify individual encodings.
All integers are little-endian; `uN` and `iN` denote unsigned and signed N-bit integers, and byte lengths count bytes rather than characters.
CRC32 uses the reflected polynomial `0xEDB88320`, initial value `0xFFFFFFFF`, and final XOR `0xFFFFFFFF`; checksums are stored as `u32`.
An ordinary `relaxed` watch can deliver a change from an in-memory WAL frame before the frame is written to the [delta log](storage-format/delta-logs.md). Only the persisted [durable slot frontier](storage-format/feed-slots.md#durable-frontier-publication) certifies a slot's deliverable WAL prefix.
A relaxed table can persist the ceiling of potentially lost live revisions in the [live feed recovery record](storage-format/revision-bookkeeping.md) without changing its version clock.
The [backup stream file](storage-format/backup-stream-file.md) is assembled from the nonempty payloads of a complete stream, from the `CKST` header through the `CKBE` trailer.
A table with `shared_durability_log` owns checked redo segments under `.chunkdb.durability/` and requires a synced durability mode. An active version 3 segment can contain a zero-filled reservation beyond the last checked group. The writer defaults to a 16 MiB reservation and accepts targets up to the format limit of 64 MiB. The directory backup inventory lists a header-only version 2 segment and a settled record that certifies the copied native WAL cut. The stream inventory uses native WAL files. [Shared durability log](storage-format/shared-durability-log.md)

While offline genesis conversion is publishing a native WAL cut, `chunkdb.native-wal.pending` holds the checked replacement table manifest. The decision is retired after the native manifest is durable and log removal has been synced. [Native WAL conversion](storage-format/shared-durability-log.md#native-wal-conversion)

The internal commit-group formats include paged restore witnesses and digest-named observation capsules for the recovery planner. [Commit group owner](storage-format/commit-group-owner.md#recovery-inventory-and-transitions)
See [compatibility](COMPATIBILITY.md), [durability](DURABILITY_CONTRACT.md), [CQL](CQL.md), and [backup](BACKUP.md) for their user-visible contracts.
See [Live-WAL recovery](storage-format/wal-recovery.md) for checkpoint replay, including WALs awaiting a background checkpoint, and how the relaxed server durably reserves revisions before the recovery session.

## Contents

- <a name="file-permissions"></a>[File permissions](storage-format/file-permissions.md)
- <a name="directory-layout"></a>[Directory layout](storage-format/directory-layout.md)
- <a name="table-directory-guard"></a>[Table directory guard](storage-format/table-directory-guard.md)
- <a name="feature-flags-and-manifests"></a>[Feature flags and manifests](storage-format/feature-flags.md)
- <a name="data-directory-manifest"></a>[Data-directory manifest](storage-format/data-directory-manifest.md)
- <a name="catalog-revision"></a>[Catalog revision](storage-format/catalog-revision.md) · <a name="applied-catalog-position"></a>[Applied catalog position](storage-format/catalog-revision.md#applied-catalog-position)
- <a name="table-manifest"></a>[Table manifest](storage-format/table-manifest.md)
- <a name="feature-activation-decision"></a>[Feature activation decision](storage-format/feature-activation.md)
- [Replication membership and genesis decision](storage-format/replication-membership.md)
- [Managed member term and vote](storage-format/replication-membership.md#local-term-and-vote)
- <a name="schema-area-and-history"></a>[Schema area and history](storage-format/schema-history.md)
- <a name="packed-chunk-state"></a>[Packed chunk state](storage-format/packed-chunk-state.md) · <a name="variable-values-vars"></a>[Variable values (VARS)](storage-format/packed-chunk-state.md#variable-values-vars)
- <a name="checkpoint-images-chk"></a>[Checkpoint images (`.chk`)](storage-format/checkpoint-images.md) · <a name="zrle"></a>[zrle](storage-format/checkpoint-images.md#zrle)
- <a name="delta-logs-wal"></a>[Delta logs (`.wal`)](storage-format/delta-logs.md)
- <a name="frames-and-records"></a>[Frames and records](storage-format/wal-frames.md)
- [WAL metadata TLVs](storage-format/wal-tlvs.md)
- <a name="live-wal-recovery"></a>[Live-WAL recovery](storage-format/wal-recovery.md)
- <a name="revision-and-snapshot-bookkeeping"></a>[Revision and snapshot bookkeeping](storage-format/revision-bookkeeping.md)
- <a name="coordinate-index-and-tombstones"></a>[Coordinate index and tombstones](storage-format/coordinate-index.md)
- <a name="secondary-indexes"></a>[Secondary index definitions, run encoding and read-only admission](storage-format/secondary-indexes.md)
- <a name="conditional-and-transaction-intents"></a>[Conditional and transaction intents](storage-format/transaction-intents.md)
- [Retained request IDs](storage-format/request-ids.md)
- <a name="commit-group-owner"></a>[Commit group owner](storage-format/commit-group-owner.md) · [Transaction counter](storage-format/commit-group-owner.md#transaction-counter) · [Observation proofs](storage-format/commit-group-owner.md#observation-proofs) · [Checkpoint coverage](storage-format/commit-group-owner.md#checkpoint-coverage) · [Rollback proofs](storage-format/commit-group-owner.md#native-rollback-proofs) · [Rollback and feed ownership](storage-format/commit-group-owner.md#additional-owner-sources) · [Recovery inventory and transitions](storage-format/commit-group-owner.md#recovery-inventory-and-transitions) · [Retained-ID ownership](storage-format/commit-group-owner.md#retained-id-ownership)
- <a name="feed-slots-and-archives"></a>[Feed slots and archives](storage-format/feed-slots.md)
- [Durable slot frontier publication](storage-format/feed-slots.md#durable-frontier-publication)
- [Slot record publication, deferred ACK retention and recovery](durability/slot-handoffs.md#periodic-acks)
- [Feed archives](storage-format/feed-archives.md)
- <a name="wal-archive"></a>[WAL archive](storage-format/wal-archive.md)
- <a name="users"></a>[Users](storage-format/users.md)
- <a name="named-migrations"></a>[Named migrations](storage-format/named-migrations.md)
- <a name="online-backup-records"></a>[Online backup records](storage-format/online-backup.md)
- <a name="backup-stream-file"></a>[Backup stream file](storage-format/backup-stream-file.md)
- <a name="quarantined-chunks"></a>[Quarantined chunks](storage-format/quarantined-chunks.md)
- <a name="checkpoint-and-verification-boundaries"></a>[Checkpoint and verification boundaries](storage-format/verification.md)
- [Shared durability log, segment rotation and retirement](storage-format/shared-durability-log.md)
- [Sealed genesis inventory](storage-format/replication-membership.md#sealed-genesis-inventory)
- [Managed directory log and applied position](storage-format/replication-membership.md#managed-directory-log), used by [committed peer fetch and catch-up](protocol/replication-group.md#fetch-committed-log-entries)
- [Table payloads and guarded directory installation](storage-format/replication-membership.md#guarded-directory-installation)
- [Compacted catalog snapshot base](storage-format/replication-membership.md#compacted-catalog-snapshot-base)
- [Managed catalog replay](storage-format/replication-membership.md#managed-catalog-replay)
