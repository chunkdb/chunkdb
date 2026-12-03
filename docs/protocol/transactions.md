# Transaction protocol

The `read_only_transactions` feature permits BEGIN READ ONLY and SCAN CHUNKS inside it.
The on-disk `commit_groups` bit records an INACTIVE storage owner in this build. Joined recovery evidence is internal. The transaction protocol exposes neither grouped writes nor commit-group request-ID lookup. See [Commit group owner](../storage-format/commit-group-owner.md#retained-id-ownership).
The [transaction commands](../reference/transactions/transaction-statements.md) can read several tables and write one table per transaction.
Transaction changes use the existing [change pushes](watch-and-durable-slots.md#watch-and-durable-slots).

`limits.txn_max_written_chunks` and `limits.txn_max_read_chunks` are the configured transaction chunk-count bounds.

The read bound counts distinct table and chunk-coordinate pairs and applies to ordinary BEGIN. READ ONLY keeps no chunk read set.

BEGIN opens a transaction on the connection. Its first executable statement, including PING or DESCRIBE, captures one directory cut for tables the session can read and records errors for authorized tables unavailable at that cut. The server charges snapshot bookkeeping to the transaction and server byte limits before registering snapshots.
An authorized statement that uses a table that was busy or advanced during capture receives `CONFLICT reason=snapshot_busy`.
Transactional GET AREA, GET BLOCKS and AGGREGATE check the table's snapshot even when the selection is empty or reads only staged writes. SCAN CHUNKS in a READ ONLY transaction checks its snapshot even for an empty page. If the snapshot was evicted for history space, the statement returns `CONFLICT reason=history_limit`.
COMMIT with writes returns the written table's revision, or null when it publishes nothing. A write to a second table returns `INVALID_ARGUMENT reason=invalid_argument` and leaves the earlier writes staged.
COMMIT with writes checks block and whole-chunk dependencies across the participating tables. A changed block value or presence, or a newer revision for a whole-chunk dependency, returns `CONFLICT reason=chunk_changed`.
Predecision cache-admission, chunk-lock and checkpoint waits can return `CONFLICT reason=duration` if the transaction deadline expires.
Earlier relaxed writes used as inputs have their own durability boundary. See the [durability contract](../durability/transaction-inputs.md).
An absent or changed snapshot table can return `CONFLICT reason=table_changed` on a table statement or COMMIT. See [Transaction statements](../reference/transactions/transaction-statements.md).
