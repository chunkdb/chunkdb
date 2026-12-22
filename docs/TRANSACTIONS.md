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

BEGIN opens a transaction. Its first statement, including PING or DESCRIBE, captures a shared snapshot of the tables the connection can read at that moment. Start a new transaction to include tables that become accessible later. If a table was busy during capture, using it returns `CONFLICT reason=snapshot_busy`. SHOW CONNECTIONS, CANCEL, and KILL CONNECTION run without taking a snapshot.

Reads see each table's captured revision and your own pending writes. Other connections see the changes only after COMMIT. The two chunks in the example share the returned version. ROLLBACK discards pending changes.

COMMIT checks that every table you used, including tables inspected with DESCRIBE, is still the one in the snapshot. DROP TABLE, SWAP TABLES, and RENAME wait while COMMIT runs on the affected tables. If the catalog change comes first, COMMIT reports `CONFLICT reason=table_changed`.

A successful write COMMIT is durable in every mode. A relaxed write that supplied an input can still be lost in a crash. When those inputs also need to survive, coordinate with their writers and run FLUSH WAL after the input writes and before BEGIN, or use synced durability on the input tables. See [Durability](DURABILITY_CONTRACT.md).

## Write several tables

A transaction can update several tables even when their revisions and chunk sizes differ. This needs the `commit_groups` feature, which new data directories enable, and WAL archiving off. For example, record the transfer count along with a move between players.

```cql
CREATE TABLE transfers (count u32) CHUNK 1 x 1
BEGIN
SET BLOCK 0 0 IN transfer_guide gold = gold - 10
SET BLOCK 2 0 IN transfer_guide gold = gold + 10
SET BLOCK 0 0 IN transfers count = 1
COMMIT
```

The server checks both tables at COMMIT and applies all changes together. The [reply](protocol/transactions.md) includes a directory transaction ID (`txn`) and the revision of each written table (`versions`). Use each table's revision for subsequent version checks. A multi-table backup captures the entire transaction or none of it. Each table's change feed carries its part with the same `txn` and the list of changed tables, and [APPLY GROUP](reference/feed/apply.md#apply-group) applies the parts together on followers.

## Send a transaction again safely

A connection can fail after COMMIT was sent and before its reply arrived. Open the transaction with `BEGIN ID $1` and a random parameter of 1 to 64 bytes, and send the same statements with the same ID again on a new connection. COMMIT applies them once, and a repeat returns the first `txn` and `versions` without writing. SHOW COMMIT looks the result up without repeating the statements. Results stay known for ten minutes by default. Single writes take ID as well. See [Request IDs](protocol/request-ids.md).

## Read-only transactions

Separate area reads and successive scan pages can observe concurrent changes. Use BEGIN READ ONLY for one snapshot across GET BLOCK, GET CHUNK, GET AREA, GET BLOCKS, AGGREGATE, and SCAN CHUNKS without SINCE, including reads from several tables. The chunk read limit does not apply. The duration, memory, and history limits do. See [Read related chunks of two tables](RELATED_DATA.md#read-related-chunks-of-two-tables).

While a snapshot is open, writes keep the earlier chunk states it needs. SHOW METRICS reports `chunkdb_txn_history_copies_total`, `chunkdb_txn_history_copied_bytes_total` and `chunkdb_txn_history_bytes`, the bytes still retained, per table.

## Handle conflicts

When a transaction commits writes, it checks every block and chunk it depends on. A single-block read or write depends on the block's presence and exact stored values. Writes to different blocks in one chunk can both commit, and a block restored to its original state passes the check. GET BLOCKS, whole-chunk and area statements, aggregates and block expressions that read chunk columns depend on the revision of each chunk they cover. A newer revision causes `CONFLICT reason=chunk_changed` even if the data was restored.

A conflict leaves your writes unapplied. A conflicting COMMIT closes the transaction. After a conflict on an earlier statement, send ROLLBACK before starting again. The CLI shell does this automatically. See [Retry a transaction](TRANSACTION_RETRY.md) and the [error list](reference/transactions/errors.md).

Retry from BEGIN, reread the inputs, and recompute the writes. Bound automatic retries. If COMMIT reports `OUTCOME_UNKNOWN`, restart the writer and check the result before repeating the operation. See [Durability](DURABILITY_CONTRACT.md).

IF VERSION, IF ABSENT, and NOW() in writes are unavailable in transactions. A block's IF condition sees the pending changes. A failed condition leaves the transaction open, so check each reply before committing. See the [transaction reference](reference/TRANSACTION_STATEMENTS.md).

## Limits

| Limit | Default |
| --- | --- |
| Lifetime from BEGIN, `--txn-max-duration-ms` (1–31,536,000,000 ms) | 5,000 ms |
| Written chunks across all tables, `--txn-max-written-chunks` | 1,024 |
| Chunks read across all tables, `--txn-max-read-chunks` | 8,192, no limit for READ ONLY |
| Changed tables | 512, fixed |
| Memory per transaction, `--txn-max-bytes` | 16 MiB |
| Memory across transactions, `--txn-total-bytes` | 256 MiB |
| Snapshot history per table, `--txn-history-bytes` | 64 MiB |
| Snapshot history across tables, `--txn-history-total-bytes` | 0, no limit across tables |

The memory limits cover snapshot bookkeeping, private copies of blocks and chunks, and the edits prepared by COMMIT. The first statement can fail with INVALID_ARGUMENT if the snapshot does not fit. A statement refused by a chunk-count, reply-size or memory limit leaves the transaction open with its earlier writes staged. A COMMIT that exceeds a memory limit ends the transaction without applying its writes.

When retained history reaches a limit, a write ends the oldest snapshots of its own table to make room. A transaction that lost its snapshot this way gets `CONFLICT reason=history_limit` when it next uses the table, even for its own pending changes.

The lifetime starts at BEGIN. Once it has passed, the next statement returns `CONFLICT reason=duration`, and so does COMMIT. ROLLBACK still succeeds. An idle connection timeout closes the connection and rolls back the transaction. See [Server flags](SERVER_FLAGS.md#transactions-and-change-feed).
