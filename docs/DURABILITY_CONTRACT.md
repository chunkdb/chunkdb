# Durability contract

In chunkdb 2.0, a durable acknowledgement means the change survives a process crash or power loss on the writer's storage. The filesystem and device must honor the required sync and atomic publication operations. Keep a verified [backup](BACKUP.md) for storage loss or damage.

An ordinary watch on a `relaxed` table can deliver a committed mutation before the WAL batch is written or synced. A process crash can lose delivered changes still buffered in memory, and power loss can also lose delivered changes written without a sync. Ordinary progress reports a live position and carries no durability guarantee. Slot delivery waits for the persisted [durable slot frontier](durability/slot-handoffs.md#durable-slot-frontier). Transaction COMMIT retains its durability in every mode.

`WATCH REPLICATION` on a relaxed primary can send that same live change before the primary publishes its checkpoint. A follower can durably apply it and retain it after the primary loses it in a crash. Both ordinary and replication watches request resync from positions that could include such a loss, including when the version clock is exhausted. See [Replication watch](durability/replication-watch.md).

New `fsync-wal` tables use native WAL by default. A single-process primary with WAL archiving off can opt into a shared durability log. A marked synced table acknowledges an ordinary write after its complete redo group is synced. Writer startup restores missing native frames and discards unmatched tentative native frames before serving. Maintenance retires a segment after a native WAL barrier makes its effects independently durable and a synced cut records that proof. This can run below the usual segment size when the table reaches its sampled disk limit. Both backup forms sync their native file copies. A directory backup preserves the feature with a materialized cut that restore rebinds to the new epoch. A stream backup encodes the same cut as native WAL for the existing stream readers. See [What success means](durability/write-acknowledgements.md) and the [shared log format](storage-format/shared-durability-log.md).

ALTER TABLE and MIGRATE refuse to set a marked table to `relaxed`. If startup encounters that combination in a stored manifest, it fences the table before opening it.

To save a [backup stream](durability/backup-and-name-changes.md), the receiver needs the complete terminator and a validated container, then must sync the saved file and its parent directory for local durability.

## Contents

- <a name="what-success-means"></a>[What success means](durability/write-acknowledgements.md)
- [Message durability](durability/messages.md)
- [Write tag durability](durability/write-tags.md)
- <a name="transaction-inputs-and-writes"></a>[Transaction inputs and writes](durability/transaction-inputs.md) · [Commit-group recovery discovery](durability/transaction-inputs.md#commit-group-recovery-discovery) · [Retained-ID ownership](durability/transaction-inputs.md#retained-id-ownership) · [Joined recovery evidence](durability/transaction-inputs.md#joined-recovery-evidence)
- <a name="slot-member-handoffs"></a>[Slot member handoffs](durability/slot-handoffs.md)
- [Durable slot frontier](durability/slot-handoffs.md#durable-slot-frontier)
- <a name="secondary-indexes"></a>[Secondary index durability, recovery and read-only refresh](durability/secondary-indexes.md)
- <a name="replication-and-loss-of-a-primary"></a>[Replication and loss of a primary](durability/primary-loss.md)
- [Replication group bootstrap, serving lease, guarded catalog replay, log compaction and peer fetch](durability/replication-group.md)
- <a name="writer-ownership"></a>[Writer ownership](durability/writer-ownership.md)
- <a name="make-earlier-writes-durable"></a>[Make earlier writes durable](durability/flush-wal.md)
- <a name="wal-archive"></a>[WAL archive](durability/wal-archive.md)
- <a name="backup-and-name-changes"></a>[Backup and name changes](durability/backup-and-name-changes.md)
- <a name="failures"></a>[Failures](durability/failures.md)
- [Catalog decision failures](durability/catalog-failures.md)
- <a name="disk-full"></a>[Disk full](durability/disk-full.md)
- <a name="replication-watch"></a>[Replication watch](durability/replication-watch.md)
- <a name="platform-requirements"></a>[Platform requirements](durability/platform-requirements.md)
- [Periodic slot ACKs and retention after a deferred write](durability/slot-handoffs.md#periodic-acks)
