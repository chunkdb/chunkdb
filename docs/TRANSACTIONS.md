# Transactions

Use a transaction to read several tables at one snapshot or commit changes to several chunks or tables together. Run BEGIN, the table statements, then COMMIT or ROLLBACK on the same connection. Closing the connection discards pending changes.

## Commit two changes together

Move 10 gold between two players whose blocks are in different chunks. The output shows versions from a fresh data directory. A directory that has been used before can return higher versions. Run this on a server where `transfer_guide` does not exist, using the [chunk-cli shell](QUICK_START.md#2-connect-the-shell).

```cql docs-check
CREATE TABLE transfer_guide (gold u16) CHUNK 2 x 2
SET BLOCK 0 0 IN transfer_guide gold = 100
SET BLOCK 2 0 IN transfer_guide gold = 100
BEGIN
GET BLOCK 0 0 FROM transfer_guide
GET BLOCK 2 0 FROM transfer_guide
SET BLOCK 0 0 IN transfer_guide gold = 90
SET BLOCK 2 0 IN transfer_guide gold = 110
GET BLOCK 2 0 FROM transfer_guide
COMMIT
```

```output
OK
1
2
OK
gold = 100
gold = 100
(applies at COMMIT)
(applies at COMMIT)
gold = 110
3
```

## Snapshot and commit

BEGIN opens a transaction. Its first executable statement, including PING or DESCRIBE, captures a shared snapshot of the tables the connection can read at that moment. Start a new transaction to include tables that become accessible later. If a table was busy during capture, using it returns `CONFLICT reason=snapshot_busy`. SHOW CONNECTIONS, CANCEL, and KILL CONNECTION can run without taking a snapshot.

Reads see each table's captured revision and your own pending writes. Other connections see the changes only after COMMIT. The two chunks in the example share the returned version. ROLLBACK discards pending changes.

COMMIT checks the identity and snapshot registration of every table you used, including tables inspected with DESCRIBE. DESCRIBE's revision is metadata. DROP TABLE, SWAP TABLES, and RENAME wait while COMMIT holds leases on the affected tables. If the catalog change wins, COMMIT reports `CONFLICT reason=table_changed`.

A successful write COMMIT is durable in every mode. A relaxed write that supplied an input can still be lost in a crash. When those inputs also need to survive, coordinate with their writers and run FLUSH WAL after the input writes and before BEGIN, or use synced durability on the input tables. See [Durability](DURABILITY_CONTRACT.md).

## Write several tables

On an exclusive writer with `commit_groups` enabled and WAL archiving off, a transaction can update two tables even when their revisions and chunk sizes differ. For example, record the transfer count along with a move between players.

```cql
CREATE TABLE transfers (count u32) CHUNK 1 x 1
BEGIN
SET BLOCK 0 0 IN transfer_guide gold = gold - 10
SET BLOCK 2 0 IN transfer_guide gold = gold + 10
SET BLOCK 0 0 IN transfers count = 1
COMMIT
```

The server checks both tables at COMMIT and applies all changes together. The [reply](protocol/transactions.md) includes a directory transaction ID (`txn`) and the revision of each written table (`versions`). Use each table's revision for subsequent version checks. SHOW STATUS includes the latest committed group ID. A multi-table backup captures the entire group or none of it. Each table's change feed carries its part with the same `txn` and the list of changed tables, and [APPLY GROUP](reference/feed/apply.md#apply-group) applies the parts together on followers.

## Send a transaction again safely

A connection can fail after COMMIT was sent and before its reply arrived. Open the transaction with BEGIN ID and a random parameter of up to 64 bytes, and send the same statements with the same ID again on a new connection. COMMIT applies them once, and a repeat returns the first `txn` and `versions` without writing. SHOW COMMIT looks the result up without repeating the statements. Results stay known for ten minutes by default. Single writes take ID as well. See [Request IDs](protocol/request-ids.md).

## Read-only transactions

Plain area reads and successive scan pages can observe concurrent changes. Use BEGIN READ ONLY for one snapshot across GET BLOCK, GET CHUNK, GET AREA, GET BLOCKS, AGGREGATE, and SCAN CHUNKS without SINCE, including reads from several tables. It keeps no chunk read set, so the chunk read limit does not apply. COMMIT still checks the identities and snapshot registrations of tables used by the transaction. The duration, bookkeeping, and history limits apply. See [Read related chunks of two tables](RELATED_DATA.md#read-related-chunks-of-two-tables).

While an older snapshot is open, point writes can copy prior chunk states to serve it. SHOW METRICS reports `chunkdb_txn_history_copies_total` and `chunkdb_txn_history_copied_bytes_total` per table. The `chunkdb_txn_history_bytes` gauge shows how many bytes are still retained. The byte metrics include bookkeeping.

## Handle conflicts

When a transaction commits writes, it checks dependencies on all tables it used. A single-block read or write depends on the block's presence and exact stored values, including NaN payloads and signed zero. Writes to different blocks in one chunk can both commit, and restoring a block's exact original state passes that check. GET BLOCKS (including point lists), whole-chunk and area statements, aggregates and block expressions that read chunk columns depend on the original producing revision of each affected chunk. A newer revision can cause `CONFLICT reason=chunk_changed` even if its data was restored. A transaction without writes checks table identities and snapshot registrations.

A conflict leaves your writes unapplied. A conflicting COMMIT closes the transaction. Following a statement conflict, a direct client can send ROLLBACK to clear the aborted transaction before starting again. The CLI shell clears statement conflicts automatically. See [Retry a transaction](TRANSACTION_RETRY.md).

Retry from BEGIN, reread the inputs, and recompute the writes. Bound automatic retries. Refresh the schema after `table_changed`, shorten the operation after `duration`, and close snapshots promptly to reduce `history_limit` conflicts. If COMMIT reports an unknown outcome, resolve it through recovery before repeating the operation. See [Durability](DURABILITY_CONTRACT.md).

IF VERSION, IF ABSENT, and NOW() in writes are unavailable in transactions. A block's IF condition can use the pending view. A failed condition leaves the transaction open and can retain a read dependency. Check each reply before committing. See [Transaction statements](reference/transactions/transaction-statements.md).

## Limits

| Limit | Default |
| --- | --- |
| Lifetime from BEGIN, `--txn-max-duration-ms` (1–31,536,000,000 ms) | 5,000 ms |
| Written chunks across all tables, `--txn-max-written-chunks` | 1,024 |
| Distinct table and chunk-coordinate pairs read, `--txn-max-read-chunks` | 8,192 for read-write transactions |
| Snapshot bookkeeping, private state, and block commit staging per transaction, `--txn-max-bytes` | 16 MiB |
| Snapshot bookkeeping, private state, and block commit staging across transactions, `--txn-total-bytes` | 256 MiB |
| Snapshot history per table, `--txn-history-bytes` | 64 MiB |
| Snapshot history across tables, `--txn-history-total-bytes` | No aggregate cap by default |

The memory limits cover snapshot bookkeeping, block observations and edits, private whole-chunk copies, and prepared block edits and history copies during COMMIT. Both byte limits count the storage retained for text and bytes values and their offsets, including any spare capacity after an edit. The first statement can fail with INVALID_ARGUMENT if capture cannot reserve bookkeeping room. Retry when capacity is available. Exceeding a memory limit at COMMIT ends the transaction without applying its writes.

A chunk-count, area or point-list response, or private-memory limit can refuse a statement and leave the transaction open with its earlier writes staged. A cancelled or oversized GET BLOCK adds no read dependency and consumes no read quota. A write that reads chunk columns can record a whole-chunk dependency before the write is refused. A later change to that chunk can then make COMMIT conflict.

SET CHUNK with a binary form checks the written-chunk and write-memory limits before decoding the form, using the minimum size of its decoded state. Once the form header, sections and schema version pass validation, the limit can return INVALID_ARGUMENT before the server decodes the values. SET CHUNK BLOCKS checks the fixed payload and presence size before loading the chunk and checks the final staged state before publication. Point-list reads and block edit batches enter the statement decision before publishing their read dependencies, staged edits, or message.

History pressure can end the oldest snapshots. At the server-wide history limit, the write ends snapshots of its own table to make room. Using that table then returns `CONFLICT reason=history_limit` even when the statement only reads or edits a private chunk.

The lifetime starts at BEGIN or BEGIN READ ONLY. An expired COMMIT returns `CONFLICT reason=duration` even before the first snapshot. ROLLBACK still succeeds. After capture, another transaction can reclaim the expired transaction's memory before its next statement. An idle connection timeout closes the connection and rolls back the transaction. See [Server flags](SERVER_FLAGS.md#transactions-and-change-feed).
