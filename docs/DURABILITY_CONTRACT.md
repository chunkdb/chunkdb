# Durability contract

In chunkdb 2.0, a durable acknowledgement means the change survives a process crash or power loss on the writer's storage. The filesystem and device must honor the required sync and atomic publication operations. Keep a verified [backup](BACKUP.md) for storage loss or damage.

Ordinary writes in `relaxed` mode can be lost after acknowledgement. Run [FLUSH WAL](durability/flush-wal.md) to make earlier acknowledged writes durable. A successful write COMMIT is durable in every mode. [Earlier relaxed inputs](durability/transaction-inputs.md) retain their own durability requirements.

An ordinary or replication watch on a `relaxed` table can deliver a commit before its WAL batch is written, so a crash can lose a change that a consumer or [follower](durability/replication-watch.md) already applied. After such a crash, every saved position that could include a lost change receives [resync](protocol/watch-and-durable-slots.md#watch-and-durable-slots). A slot delivers only through its [durable frontier](durability/slot-handoffs.md#durable-slot-frontier).

New `fsync-wal` primary tables use the [shared durability log](storage-format/shared-durability-log.md) by default when WAL archiving is off. `--no-shared-durability-log` selects native WAL for new tables. Existing tables keep their recorded path. A marked table requires synced durability and acknowledges ordinary writes only after the redo group is synced. See [What success means](durability/write-acknowledgements.md).

The server runs due relaxed checkpoints on maintenance workers by default. A write rejected before a mutation because of a failed checkpoint applies nothing.

[Secondary indexes](durability/secondary-indexes.md) follow the chunk write's decision. A multi-chunk COMMIT or APPLY publishes all its index replacements together. After a crash, the writer resolves the data first and then repairs indexes.

Cross-table COMMIT syncs all member WALs before one directory decision. Before that decision, recovery discards every member. After it, recovery verifies the complete group and finishes installing it before opening tables. Missing committed data stops startup. See [Transaction inputs and writes](durability/transaction-inputs.md).

In a replication group with [synchronous writes](durability/replication-group.md#synchronous-writes), success means that a majority of the voters has the write durable, in every durability mode.

To save a [backup stream](durability/backup-and-name-changes.md), receive the terminator, validate the container and sync both the file and its parent directory.

## Contents

- <a name="what-success-means"></a>[What success means](durability/write-acknowledgements.md)
- [Message durability](durability/messages.md)
- [Write tag durability](durability/write-tags.md)
- <a name="transaction-inputs-and-writes"></a>[Transaction inputs and writes](durability/transaction-inputs.md)
- <a name="slot-member-handoffs"></a>[Slot member handoffs](durability/slot-handoffs.md)
- [Durable slot frontier](durability/slot-handoffs.md#durable-slot-frontier)
- <a name="secondary-indexes"></a>[Secondary index durability, recovery and read-only refresh](durability/secondary-indexes.md)
- <a name="replication-and-loss-of-a-primary"></a>[Replication and loss of a primary](durability/primary-loss.md)
- [Replication group bootstrap, directory replay, guarded snapshot installation, log compaction and running catch-up](durability/replication-group.md)
- [Local replication term and vote durability](durability/replication-group.md#local-term-and-vote-durability)
- [Synchronous writes of a replication group](durability/replication-group.md#synchronous-writes)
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
