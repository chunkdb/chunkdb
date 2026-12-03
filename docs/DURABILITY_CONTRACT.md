# Durability contract

In chunkdb 2.0, a durable acknowledgement means the change survives a process crash or power loss on the writer's storage. The filesystem and device must honor the required sync and atomic publication operations. Keep a verified [backup](BACKUP.md) for storage loss or damage.

An explicitly prepared standalone synced writer with `shared_durability_log` can acknowledge an ordinary write once its complete redo group is synced. Writer startup restores missing native frames and discards unmatched tentative native frames before serving. Maintenance retires a segment after a native WAL barrier makes its effects independently durable and a synced cut records that proof. See [What success means](durability/write-acknowledgements.md) and the [shared log format](storage-format/shared-durability-log.md).

## Contents

- <a name="what-success-means"></a>[What success means](durability/write-acknowledgements.md)
- [Message durability](durability/messages.md)
- [Write tag durability](durability/write-tags.md)
- <a name="transaction-inputs-and-writes"></a>[Transaction inputs and writes](durability/transaction-inputs.md) · [Commit-group recovery discovery](durability/transaction-inputs.md#commit-group-recovery-discovery)
- <a name="slot-member-handoffs"></a>[Slot member handoffs](durability/slot-handoffs.md)
- <a name="secondary-indexes"></a>[Secondary index durability, recovery and read-only refresh](durability/secondary-indexes.md)
- <a name="replication-and-loss-of-a-primary"></a>[Replication and loss of a primary](durability/primary-loss.md)
- [Replication group bootstrap durability](durability/replication-group.md)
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
