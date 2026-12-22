# Durability contract

In chunkdb 2.0, a durable acknowledgement means the change survives a process crash or power loss on the writer's storage. The filesystem and device must honor the required sync and atomic publication operations. Keep a verified [backup](BACKUP.md) for storage loss or damage.

An ordinary watch on a `relaxed` table can deliver a committed mutation before the WAL batch is written or synced. A process crash can lose delivered changes still buffered in memory, and power loss can also lose delivered changes written without a sync. Ordinary progress reports a live position and carries no durability guarantee. Slot delivery waits for the persisted [durable slot frontier](durability/slot-handoffs.md#durable-slot-frontier). Transaction COMMIT retains its durability in every mode.

`WATCH REPLICATION` on a relaxed primary can send that same live change before the primary publishes its checkpoint. A follower can durably apply it and retain it after the primary loses it in a crash. Both ordinary and replication watches request resync from positions that could include such a loss, including when the version clock is exhausted. See [Replication watch](durability/replication-watch.md).

New single-process `fsync-wal` primary tables use the shared durability log by default when WAL archiving is off. `--no-shared-durability-log` selects native WAL for new tables. Ordinary opens use the feature recorded in the table manifest. A marked synced table acknowledges an ordinary write after its complete redo group is synced, including groups that overwrite previously synced zeros. Writer startup recognizes unused zero padding, discards an interrupted terminal group, restores missing native frames and discards unmatched tentative native frames before serving. Maintenance retires a segment after a native WAL barrier makes its effects independently durable and a synced cut records that proof. This can run below the configured segment target when the table reaches its sampled disk limit. Both backup forms sync their native file copies. A directory backup preserves the feature with a materialized cut that restore rebinds to the new epoch. A stream backup encodes the same cut as native WAL for the existing stream readers. See [What success means](durability/write-acknowledgements.md) and the [shared log format](storage-format/shared-durability-log.md).

ALTER TABLE and MIGRATE refuse to set an existing marked table to `relaxed`. A migration unit that creates a table selects its WAL path from the final table options. If startup encounters a stored mark with `relaxed` durability, it fences the table before opening it.

A shared-log rotation can retry with a header-only successor when preparation of the private padding reports exhausted space or filesystem quota. The successor and active cut must still be synced before appends switch segments, and the existing native WAL barrier and durable retirement cut still precede deletion. A failed feature activation can discard empty preparations only when the activation decision is confirmed absent. [Shared durability log](storage-format/shared-durability-log.md#settled-prefix-and-segment-rotation)

Offline genesis conversion recovers each marked table, completes native WAL barriers and durably checkpoints every live chunk. It syncs retained WALs in native form and closes the shared writer before recording its conversion decision. The native manifest and its directory are durable before the shared log can be removed. The decision remains through the durable removal, so another conversion invocation can resume after an interruption. [Native WAL conversion format](storage-format/shared-durability-log.md#native-wal-conversion)

The server runs due relaxed checkpoints on maintenance workers by default. Use [FLUSH WAL](durability/flush-wal.md) to make earlier acknowledged relaxed writes durable. A write rejected before a mutation because of a failed checkpoint applies nothing.

[Secondary indexes](durability/secondary-indexes.md) follow the chunk write's decision. A multi-chunk COMMIT or APPLY publishes all its index replacements together. Checkpoints sync the index runs and manifests before replacing a chunk's replay base. After a crash, the writer resolves the data first and repairs indexes from checkpoint images, retained deletions and surviving WAL.

To save a [backup stream](durability/backup-and-name-changes.md), the receiver needs the complete terminator and a validated container, then must sync the saved file and its parent directory for local durability.

Cross-table COMMIT syncs all member WALs before one directory decision. Before that decision recovery discards every member. After it, recovery verifies the complete group and finishes installing it before opening tables. Missing committed data stops startup. [Transaction inputs and writes](durability/transaction-inputs.md)

The internal commit-group planner distinguishes an incomplete relaxed observation from damage or loss required by certified durability. [Whole-group recovery plans](durability/transaction-inputs.md#whole-group-recovery-plans)

## Contents

- <a name="what-success-means"></a>[What success means](durability/write-acknowledgements.md)
- [Message durability](durability/messages.md)
- [Write tag durability](durability/write-tags.md)
- <a name="transaction-inputs-and-writes"></a>[Transaction inputs and writes](durability/transaction-inputs.md) · [Commit-group recovery discovery](durability/transaction-inputs.md#commit-group-recovery-discovery) · [Retained-ID ownership](durability/transaction-inputs.md#retained-id-ownership) · [Joined recovery evidence](durability/transaction-inputs.md#joined-recovery-evidence) · [Whole-group recovery plans](durability/transaction-inputs.md#whole-group-recovery-plans)
- <a name="slot-member-handoffs"></a>[Slot member handoffs](durability/slot-handoffs.md)
- [Durable slot frontier](durability/slot-handoffs.md#durable-slot-frontier)
- <a name="secondary-indexes"></a>[Secondary index durability, recovery and read-only refresh](durability/secondary-indexes.md)
- <a name="replication-and-loss-of-a-primary"></a>[Replication and loss of a primary](durability/primary-loss.md)
- [Replication group bootstrap, directory replay, guarded snapshot installation, log compaction and running catch-up](durability/replication-group.md)
- [Local replication term and vote durability](durability/replication-group.md#local-term-and-vote-durability)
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
