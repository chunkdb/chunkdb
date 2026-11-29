# Transactions

A transaction reads several tables from one snapshot and can commit changes to one table atomically.

Suppose two players exchange gold stored in different chunks.
You need both balances to change together, even after a crash.
In the [CLI shell](QUICK_START.md#2-connect-the-shell), write both before committing:

```cql docs-check session=main
CREATE TABLE world (gold u16) CHUNK 2 x 2
BEGIN
SET BLOCK 0 0 IN world gold = 90
SET BLOCK 2 0 IN world gold = 110
COMMIT
```

```output
OK
OK
(applies at COMMIT)
(applies at COMMIT)
1
```

## Guarantees

- Your first executable statement after BEGIN, including PING or DESCRIBE, captures one directory cut for tables you have READ access to. A table that cannot be included stays unavailable for that attempt. If it was busy during capture, using it returns `CONFLICT reason=snapshot_busy`.
- Start a new transaction to include a table you gain access to after capture.
- Reads see the captured revision of their table and your own pending writes to that table.
- The first staged write selects the transaction's write table. A write to a second table returns `INVALID_ARGUMENT` and leaves the earlier writes staged.
- Other connections see none of your changes before COMMIT.
- COMMIT with writes checks every chunk you read or wrote, including reads from other tables, for intervening changes.
- DESCRIBE's snapshot revision is informational. COMMIT checks the described table's identity and snapshot registration. A data write elsewhere in that table only conflicts if it changes a chunk in the transaction's read or write set.
- COMMIT checks that the tables you used still have their original identities and snapshot owners. DROP, SWAP and RENAME wait while COMMIT holds their table leases.
- A successful COMMIT survives a crash in every durability mode.
- A conflict applies none of your transaction's writes; retry the complete operation.

Plain GET AREA reads chunks separately and can see a partially observed multi-chunk commit.
Use a transaction when those chunks must share one consistent view.
An ordinary transaction with no staged writes checks that the snapshots of its touched tables are still registered.

COMMIT makes its own writes durable. A relaxed write that supplied an input can still be lost in a crash. Coordinate with the input writers and run FLUSH WAL after the input writes but before BEGIN, or use synced durability on the input tables. [Durability contract](DURABILITY_CONTRACT.md)

## Read-only transactions

`BEGIN READ ONLY` reads the same directory cut with GET, AGGREGATE and SCAN CHUNKS.
It keeps no chunk read set, so `--txn-max-read-chunks` does not apply. COMMIT checks the identities and snapshot registrations of the tables it used.
`--txn-max-duration-ms` and `--txn-history-bytes` bound it as any transaction.

While a snapshot is open, a write copies the state of the chunk it changes and keeps the copy while an older open snapshot needs it.
Without an open snapshot writes copy nothing.
`chunkdb_txn_history_copies_total` and `chunkdb_txn_history_copied_bytes_total` in SHOW METRICS count these copies and their bytes, bookkeeping included, and `chunkdb_txn_history_bytes` is what is kept now, each per table with a `table` label.
A long scan beside heavy writes therefore costs memory up to `--txn-history-bytes` per table, after which the oldest transaction ends with CONFLICT reason=history_limit.

## Limits

| Limit | Default or maximum |
| --- | --- |
| Duration from BEGIN | 5000 ms, `--txn-max-duration-ms` |
| Written chunks in one table | 1024, `--txn-max-written-chunks` |
| Distinct table and chunk-coordinate pairs read, except READ ONLY | 8192, `--txn-max-read-chunks` |
| Snapshot bookkeeping and private written chunks per transaction | 16777216 bytes, `--txn-max-bytes` |
| Snapshot bookkeeping and private written chunks across transactions | 268435456 bytes, `--txn-total-bytes` |
| Earlier chunk states per table | 67108864 bytes, `--txn-history-bytes` |
| Earlier chunk states across tables | no limit, `--txn-history-total-bytes` |

Exceeding a chunk-count, area-response or write-memory limit rejects the statement and leaves the transaction open without adding its reads or writes.
Capture reserves its bookkeeping budget before registering snapshots. If the budget is full, the first statement fails with INVALID_ARGUMENT and can be retried when capacity is available.
SET CHUNK is checked against the written-chunk and write-memory limits before the form is decoded, by the smallest size the chunk state it writes can take.
A form over a limit receives INVALID_ARGUMENT for that limit, even when it is also malformed.
History pressure ends the oldest transactions with CONFLICT; past `--txn-history-total-bytes`, those of the table whose write needs room.
A table change or expired duration also ends the transaction's work.
Past its duration, a transaction that has captured a snapshot ends on the next statement the connection runs, or earlier when another transaction needs its share of `--txn-total-bytes`.
An idle connection closes after `--idle-connection-timeout-ms` even with a transaction open, which rolls it back.

See [Transaction statements](reference/TRANSACTION_STATEMENTS.md), [Retry a transaction](TRANSACTION_RETRY.md), and [Durability](DURABILITY_CONTRACT.md).
