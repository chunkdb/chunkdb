# Durability contract

In chunkdb 2.0, a durable acknowledgement means the change survives a process crash or power loss on the writer's storage. The filesystem and device must honor the required sync and atomic publication operations. Keep a verified [backup](BACKUP.md) for storage loss or damage.

New single-process server tables in `fsync-wal` use a shared durability log by default when WAL archiving is off and the table is a primary. A marked synced table acknowledges an ordinary write after its complete redo group is synced. Writer startup restores missing native frames and discards unmatched tentative native frames before serving. Maintenance retires a segment after a native WAL barrier makes its effects independently durable and a synced cut records that proof. Backups sync copies of the native WALs before publishing a materialized cut that restore rebinds to the new epoch. See [What success means](durability/write-acknowledgements.md) and the [shared log format](storage-format/shared-durability-log.md).

To save a [backup stream](durability/backup-and-name-changes.md), the receiver needs the complete terminator and a validated container, then must sync the saved file and its parent directory for local durability.

## Contents

- <a name="what-success-means"></a>[What success means](durability/write-acknowledgements.md)
- [Message durability](durability/messages.md)
- [Write tag durability](durability/write-tags.md)
- <a name="transaction-inputs-and-writes"></a>[Transaction inputs and writes](durability/transaction-inputs.md) · [Commit-group recovery discovery](durability/transaction-inputs.md#commit-group-recovery-discovery) · [Retained-ID ownership](durability/transaction-inputs.md#retained-id-ownership)
- <a name="slot-member-handoffs"></a>[Slot member handoffs](durability/slot-handoffs.md)
- [Durable slot frontier](durability/slot-handoffs.md#durable-slot-frontier)
- <a name="secondary-indexes"></a>[Secondary index durability, recovery and read-only refresh](durability/secondary-indexes.md)
- <a name="replication-and-loss-of-a-primary"></a>[Replication and loss of a primary](durability/primary-loss.md)
- [Replication group bootstrap, serving lease and guarded catalog replay](durability/replication-group.md)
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
