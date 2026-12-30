# Protocol in chunkdb

Start a connection with [HELLO 3](protocol/transport-and-greeting.md). Send one [CQL statement](CQL.md) per line, followed by any [parameter frames](protocol/parameters.md). Ordinary replies arrive in request order, even when [pipelined](protocol/reply-encoding.md#pipelined-replies). A TCP or TLS read can contain several replies or part of one.

[WATCH](protocol/watch-and-durable-slots.md) switches the connection to a push stream. A successful ACK has no reply. [BACKUP STREAM](protocol/backup-stream.md) returns a sequence of bulk frames. Wait for the empty terminator before sending another request.

Cross-table [COMMIT](protocol/transactions.md) returns a transaction ID and per-table revisions. SHOW STATUS includes the latest committed group ID. A pending group requires a writer restart for [recovery](reference/tables/recovery.md).

For replication groups, the [control protocol](protocol/replication-group.md) supports peer admission, elections, membership changes and bounded fetches of the leader's directory. It also lists the [replies to writes in a group](protocol/replication-group.md#synchronous-writes).

See [Users and rights](USERS.md) for access, [compatibility](COMPATIBILITY.md#protocol) for extension rules and [unknown column types](COMPATIBILITY.md#unknown-column-types), and [write acknowledgements](durability/write-acknowledgements.md) for durability.

## Contents

- <a name="transport-and-greeting"></a>[Transport and greeting](protocol/transport-and-greeting.md)
- [HELLO capabilities](protocol/hello-features.md)
- [Statement and reply deadlines](protocol/deadlines.md)
- [Transaction protocol and commit results](protocol/transactions.md) · [RECOVER TABLE](reference/tables/recovery.md)
- <a name="session-controls"></a>[Session controls](protocol/session-controls.md)
- <a name="backup-stream"></a>[Backup stream](protocol/backup-stream.md)
- <a name="manual-promotion"></a>[Manual promotion](protocol/manual-promotion.md)
- [Replication group membership, peer admission, elections and directory transfer](protocol/replication-group.md)
- [Clusters and range maps](protocol/cluster.md)
- [Read positions and AFTER](protocol/read-positions.md)
- <a name="wal-archive-restore"></a>[WAL archive restore](protocol/wal-archive-restore.md)
- <a name="parameters"></a>[Parameters](protocol/parameters.md)
- <a name="read-metadata"></a>[Read metadata](protocol/read-metadata.md)
- [Secondary index statements, build progress and catalog fields](protocol/secondary-indexes.md)
- [Table stats in the protocol](protocol/table-stats.md)
- [Area paging and downsampling](protocol/area-paging.md)
- [Area writes and SET CHUNKS](protocol/area-writes.md)
- [SCAN CHUNKS and block selection](protocol/scan-chunks.md)
- [Aggregate replies](protocol/aggregate.md)
- <a name="block-batches"></a>[Block batches](protocol/block-batches.md)
- <a name="block-lookups-by-value"></a>[Block lookups by value, including transactions and read-only servers](protocol/secondary-indexes.md#block-lookups-by-value)
- <a name="returning"></a>[RETURNING](protocol/returning.md)
- <a name="write-tags"></a>[Write tags](protocol/write-tags.md)
- [Request IDs and SHOW COMMIT](protocol/request-ids.md)
- <a name="messages"></a>[Messages](protocol/messages.md)
- <a name="chunk-form"></a>[Chunk form](protocol/chunk-form.md)
- <a name="reply-encoding"></a>[Reply encoding](protocol/reply-encoding.md)
- <a name="migration-replies"></a>[Migration replies](protocol/migration-replies.md)
- [Change feed protocol](protocol/watch-and-durable-slots.md) · <a name="watch-and-durable-slots"></a>[WATCH and durable slots](protocol/watch-and-durable-slots.md#watch-and-durable-slots)
- <a name="slot-members"></a>[Slot members](protocol/slot-members.md)
- <a name="ending-a-watch"></a>[Ending a watch](protocol/ending-a-watch.md)
- [WATCH CATALOG protocol](protocol/watch-catalog.md)
- [WATCH REPLICATION, APPLY and APPLY GROUP protocol](protocol/watch-replication.md)
- [APPLY CATALOG and SHOW APPLIED CATALOG](reference/feed/apply.md#apply-catalog)
- [Slot takeover](protocol/slot-takeover.md)
- <a name="errors-and-uris"></a>[Errors and URIs](protocol/errors.md)
- [WAL barrier and repair errors](protocol/barrier-errors.md)
- [Disk-full replies](protocol/disk-full.md)
- [Client URIs](protocol/client-uris.md)
- <a name="connection-closing-replies"></a>[Connection-closing replies](protocol/connection-closing-replies.md)
- [ENABLE FEATURE replies and error precedence](reference/tables/feature-activation.md)
