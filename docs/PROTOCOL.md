# Protocol in chunkdb

A chunkdb 2.0 connection starts with HELLO 3 and sends one CQL statement per line. Ordinary replies arrive in request order even when [requests are pipelined](protocol/reply-encoding.md#pipelined-replies).
One TCP read or TLS read can contain several replies or part of a reply. Parse each reply using its protocol framing.
WATCH changes the connection into a push stream, where a successful ACK has no reply. [Periodic slot ACK persistence](durability/slot-handoffs.md#periodic-acks) happens asynchronously. Retention defers a slot's loss decision during the bounded retry window for an ACK batch that failed before replacement.
An ordinary watch on a `relaxed` table can send an in-memory commit before its WAL batch is written. Its changes and progress describe live state and can cover writes lost in a crash. Recovery can reject such a position with `resync` even in the same epoch. See [WATCH and durable slots](protocol/watch-and-durable-slots.md#watch-and-durable-slots).
Slot watches send changes and progress through the table's persisted [durable frontier](durability/slot-handoffs.md#durable-slot-frontier).
BACKUP STREAM is a single reply with a sequence of bounded bulk frames. Send the next request after receiving the final empty bulk.
An ordinary write on a table with `shared_durability_log` can share one synced redo group with other writes. New single-process `fsync-wal` primary tables use this path by default when WAL archiving is off. Success follows a sync of the complete group even when the group is written into reserved segment space. Shared segment versions are local storage metadata. SHOW STATUS lists the feature per table and HELLO stays unchanged. BACKUP STREAM sends a native WAL copy of each marked table in the existing stream inventory. [Durability contract](DURABILITY_CONTRACT.md) · [Feature activation](reference/tables/feature-activation.md) · [Backup stream](protocol/backup-stream.md)
ALTER TABLE and MIGRATE return `INVALID_ARGUMENT` when asked to set an existing marked table to `relaxed`. A migration unit that creates a table selects the WAL path from its final options. SHOW STATUS lists any table fenced at startup for a stored mark with `relaxed` durability. Native WAL conversion for replication genesis runs offline through server flags and uses no CQL statement. [Migration statements](reference/migrations/migrate.md) · [Bootstrap a group](reference/server/replication-group.md#bootstrap-a-group)
[CQL](CQL.md) defines statements and [Users and rights](USERS.md) defines access. See [Protocol compatibility](COMPATIBILITY.md#protocol) for extension rules and how to read [unknown column types](COMPATIBILITY.md#unknown-column-types).
In relaxed mode, a successful write reply can arrive before the server's background checkpoint. Chunk revisions are ordered tokens and can have gaps after a restart. [Write acknowledgements](durability/write-acknowledgements.md)

For managed groups, the [control protocol](protocol/replication-group.md) supports peer admission, PING and bounded fetches of retained committed directory log entries. The startup receiver uses those fetches to check the source's committed term and prove continuity from its local applied position. The [directory log and its snapshot base](storage-format/replication-membership.md#managed-directory-log), sealed genesis inventory and catalog replay belong to local storage.

Commit-group owners remain INACTIVE. [RECOVER TABLE](reference/tables/recovery.md) continues to refuse unresolved GROUP WAL frames. Checked observation and restore witnesses belong to internal recovery and add no protocol capabilities or replies.

## Contents

- <a name="transport-and-greeting"></a>[Transport and greeting](protocol/transport-and-greeting.md)
- [HELLO capabilities](protocol/hello-features.md)
- [Statement and reply deadlines](protocol/deadlines.md)
- [Transaction protocol and write-table limit](protocol/transactions.md) · [RECOVER TABLE](reference/tables/recovery.md)
- <a name="session-controls"></a>[Session controls](protocol/session-controls.md)
- <a name="backup-stream"></a>[Backup stream](protocol/backup-stream.md)
- <a name="manual-promotion"></a>[Manual promotion](protocol/manual-promotion.md)
- [Replication group membership, peer admission and committed log fetch](protocol/replication-group.md)
- <a name="wal-archive-restore"></a>[WAL archive restore](protocol/wal-archive-restore.md)
- <a name="parameters"></a>[Parameters](protocol/parameters.md)
- <a name="read-metadata"></a>[Read metadata](protocol/read-metadata.md)
- [Secondary index statements, build progress and catalog fields](protocol/secondary-indexes.md)
- [Table stats in the protocol](protocol/table-stats.md)
- [Area paging and downsampling](protocol/area-paging.md)
- [SCAN CHUNKS and block selection](protocol/scan-chunks.md)
- [Aggregate replies](protocol/aggregate.md)
- <a name="block-batches"></a>[Block batches](protocol/block-batches.md)
- <a name="block-lookups-by-value"></a>[Block lookups by value, including transactions and read-only servers](protocol/secondary-indexes.md#block-lookups-by-value)
- <a name="returning"></a>[RETURNING](protocol/returning.md)
- <a name="write-tags"></a>[Write tags](protocol/write-tags.md)
- <a name="messages"></a>[Messages](protocol/messages.md)
- <a name="chunk-form"></a>[Chunk form](protocol/chunk-form.md)
- <a name="reply-encoding"></a>[Reply encoding](protocol/reply-encoding.md)
- <a name="migration-replies"></a>[Migration replies](protocol/migration-replies.md)
- [Change feed protocol](protocol/watch-and-durable-slots.md) · <a name="watch-and-durable-slots"></a>[WATCH and durable slots](protocol/watch-and-durable-slots.md#watch-and-durable-slots)
- <a name="slot-members"></a>[Slot members](protocol/slot-members.md)
- <a name="ending-a-watch"></a>[Ending a watch](protocol/ending-a-watch.md)
- [WATCH CATALOG protocol](protocol/watch-catalog.md)
- [WATCH REPLICATION and APPLY protocol](protocol/watch-replication.md)
- [APPLY CATALOG and SHOW APPLIED CATALOG](reference/feed/apply.md#apply-catalog)
- [Slot takeover](protocol/slot-takeover.md)
- <a name="errors-and-uris"></a>[Errors and URIs](protocol/errors.md)
- [WAL barrier and repair errors](protocol/barrier-errors.md)
- [Disk-full replies](protocol/disk-full.md)
- [Client URIs](protocol/client-uris.md)
- <a name="connection-closing-replies"></a>[Connection-closing replies](protocol/connection-closing-replies.md)
- [ENABLE FEATURE replies and error precedence](reference/tables/feature-activation.md)
