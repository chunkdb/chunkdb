# Transactions

Use a transaction to read one consistent view of a table or commit changes to several of its chunks together. Run BEGIN, the table statements, then COMMIT or ROLLBACK on the same connection. Closing the connection discards pending changes.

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

The first data statement chooses the table and takes its snapshot. Later reads see that snapshot plus your pending writes. Other connections see the writes only after COMMIT. The two modified chunks share the returned version. A successful write COMMIT is durable in every mode. See [Durability](DURABILITY_CONTRACT.md).

## Read-only transactions

Plain area reads and successive scan pages can observe concurrent changes. Use BEGIN READ ONLY to keep one snapshot across GET BLOCK, GET CHUNK, GET AREA, GET BLOCKS, AGGREGATE, and SCAN CHUNKS without SINCE. It keeps no read set, and COMMIT or ROLLBACK releases the snapshot. The duration and history limits still apply.

While a snapshot is open, a point write can copy the prior state of its chunk for that snapshot. This can add copy work and memory use during a long scan. SHOW METRICS reports `chunkdb_txn_history_copies_total` and `chunkdb_txn_history_copied_bytes_total` per table. The `chunkdb_txn_history_bytes` gauge shows how many bytes are still retained.

## Handle conflicts

When a read-write transaction commits changes, it checks every chunk read or written for changes since the snapshot. A concurrent write to a different block of the same chunk can cause `CONFLICT reason=chunk_changed`. A read-write transaction without writes can commit while its snapshot stays valid. See [Transaction statements](reference/TRANSACTION_STATEMENTS.md).

A CONFLICT leaves your writes unapplied. A conflicting COMMIT closes the transaction. After a statement conflict, a direct client can send ROLLBACK to clear the aborted transaction before starting again. The CLI shell clears statement conflicts automatically. See [Retry a transaction](TRANSACTION_RETRY.md) for a two-connection example.

Retry from BEGIN, reread the inputs, and recompute the writes. Refresh the schema after `table_changed`, shorten the operation after `duration`, and close snapshots promptly to reduce `history_limit` conflicts. Bound automatic retries. If a commit reports an unknown outcome, resolve it through recovery before repeating the operation. See [Durability](DURABILITY_CONTRACT.md).

IF VERSION, IF ABSENT, and NOW() in writes are unavailable inside transactions. A block's IF condition can use the pending view. A failed condition leaves the transaction open, so check each reply before committing. See [Transaction errors](reference/TRANSACTION_STATEMENTS.md#errors).

## Limits

| Limit | Default |
| --- | --- |
| Lifetime from BEGIN, `--txn-max-duration-ms` | 5,000 ms |
| Written chunks, `--txn-max-written-chunks` | 1,024 |
| Read chunks, `--txn-max-read-chunks` | 8,192 for read-write transactions |
| Private write memory per transaction, `--txn-max-bytes` | 16 MiB |
| Private write memory across transactions, `--txn-total-bytes` | 256 MiB |
| Snapshot history per table, `--txn-history-bytes` | 64 MiB |
| Snapshot history across tables, `--txn-history-total-bytes` | No aggregate cap by default |

History pressure can end the oldest snapshots with CONFLICT. When a chunk-count, area-response, or private-memory limit refuses a statement, the transaction stays open without applying its writes. A write that reads a chunk for an IF condition, a computed value, or RETURNING can leave that chunk in the read set even if the write is refused. A later change to that chunk can make a COMMIT of other staged writes conflict. The idle connection timeout can close the connection and roll back its transaction. See [Server flags](SERVER_FLAGS.md#transactions-and-change-feed).
