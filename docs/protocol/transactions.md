# Transaction protocol

The `read_only_transactions` feature permits BEGIN READ ONLY and SCAN CHUNKS inside it.
The [transaction commands](../reference/transactions/transaction-statements.md) use one snapshot vector across all tables. Writing multiple tables requires `commit_groups` and an exclusive writer with WAL archiving off. Archive seals can advance each table independently, so COMMIT refuses a cross-table write with `INVALID_ARGUMENT reason=archive_enabled` while archiving is enabled. A transaction with an ID has the same requirements also for one table.
Transaction changes use the existing [change pushes](watch-and-durable-slots.md#watch-and-durable-slots).

`limits.txn_max_written_chunks` and `limits.txn_max_read_chunks` are the configured transaction chunk-count bounds.

Both bounds count distinct table and chunk-coordinate pairs across ordinary BEGIN. READ ONLY keeps no chunk read set.

BEGIN opens a transaction on the connection. Its first executable statement, including PING or DESCRIBE, captures one directory cut for tables the session can read and records errors for authorized tables unavailable at that cut. The server charges snapshot bookkeeping to the transaction and server byte limits before registering snapshots.
An authorized statement that uses a table that was busy or advanced during capture receives `CONFLICT reason=snapshot_busy`.
Every transactional table statement checks its snapshot, including empty pages and reads or edits served entirely from a private chunk. If the snapshot was evicted for history space, the statement returns `CONFLICT reason=history_limit`.
GET BLOCK records its read only after preparing the reply. Cancellation or a reply over the byte limit adds no dependency to COMMIT.
The lifetime starts at BEGIN, including BEGIN READ ONLY. COMMIT after expiry returns `CONFLICT reason=duration` even if no snapshot was captured. With BEGIN ID it first looks for the result of an earlier commit with that ID, and an expired COMMIT leaves the ID free for a retry.
COMMIT returns null when it publishes nothing. With one write table it returns the table revision as an integer. With several write tables and at least one change it returns a RESP3 map with two fields. A transaction opened by BEGIN ID that stages a write returns the map for one table too, and its COMMIT can answer an earlier commit with that ID. See [Request IDs](request-ids.md).

| Key | RESP3 value |
| --- | --- |
| `txn` | Positive integer identifying the committed group in this data directory |
| `versions` | Map from staged write table names to integer revisions, with null for an unchanged table |

For example, `{"txn": 7, "versions": {"terrain": 42, "entities": 15}}` shows the decoded result of one commit. Revisions are local to each table. A read-only dependency has no entry. Map ordering is unspecified. After the first successful group, SHOW STATUS includes `txn`, the latest committed group ID. Reservations can leave gaps. Full restore creates a new directory with its own counter. A group ID does not identify a retry or replace a table revision in IF VERSION. Use a [request ID](request-ids.md) to retry safely. A full restore of a backup with retained request IDs continues the source counter. [Change, chunks and replication pushes](watch-and-durable-slots.md) of a transaction that wrote several tables carry the same `txn` and list its changed tables. One transaction changes at most 512 tables.

DROP, SWAP and RENAME wait for an admitted commit on their tables. If COMMIT reports `OUTCOME_UNKNOWN stage=transaction_commit_sync`, restart the writer to resolve the directory decision before retrying. Until then RECOVER TABLE and DROP TABLE on an affected table return `INVALID_ARGUMENT reason=transaction_recovery`.
COMMIT with writes checks block and whole-chunk dependencies across the participating tables. A changed block value or presence, or a newer revision for a whole-chunk dependency, returns `CONFLICT reason=chunk_changed`.
Predecision cache-admission, chunk-lock and checkpoint waits can return `CONFLICT reason=duration` if the transaction deadline expires.
Earlier relaxed writes used as inputs have their own durability boundary. See the [durability contract](../durability/transaction-inputs.md).
An absent or changed snapshot table can return `CONFLICT reason=table_changed` on a table statement or COMMIT. See [Transaction statements](../reference/transactions/transaction-statements.md).
