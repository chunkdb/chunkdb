# Transaction statements

## Syntax

```text
BEGIN [READ ONLY | [TAG $n] [ID $n]]
COMMIT
ROLLBACK
SHOW COMMIT $1
```

## Arguments

- `READ ONLY`: the transaction only reads, has no chunk read limit and may run SCAN CHUNKS.
- `TAG $n` sets the transaction's [write tag](../../protocol/write-tags.md#write-tags) to a parameter of 0 to 256 bytes. BEGIN without TAG uses the HELLO `default_tag` if there is one.
- `ID $n` lets you send the whole transaction again after a lost reply: COMMIT applies it once and answers a repeat with the first result. The parameter is 1 to 64 bytes. See [Request IDs](../../protocol/request-ids.md).
- `AFTER` before BEGIN makes the transaction wait until a member of a replication group has reached a [position](../../protocol/read-positions.md#require-a-position).
- `SHOW COMMIT $1` looks up the result of a write or transaction with that ID.

## Returns

- BEGIN and ROLLBACK: `OK`.
- Writes before COMMIT return null unless they use RETURNING. Area writes, COPY, MOVE and SET CHUNKS return their [map](../../protocol/area-writes.md) with null `versions`. The CLI prints the null as `(applies at COMMIT)`.
- COMMIT with writes in one table returns one revision shared by every changed chunk.
- COMMIT with writes in several tables, or with writes after BEGIN ID, returns a [map](../../protocol/transactions.md) with a directory transaction ID (`txn`) and the revision of each written table (`versions`), null for an unchanged table.
- COMMIT that publishes no change returns null, printed as `(nothing written)` in the CLI shell. So does COMMIT of a READ ONLY transaction.
- SHOW COMMIT: a map with `txn`, `versions` and `durability`, or null for an ID without a known commit. It does not run inside a transaction.

## Notes

A transaction runs GET BLOCK, GET CHUNK, GET AREA, GET BLOCKS, AGGREGATE, [EXPLAIN](../blocks/explain.md) of a read it can run, SET BLOCK, DELETE BLOCK, SET CHUNK, SET CHUNKS, [SET and DELETE over an area](../chunks/area-writes.md), [COPY and MOVE](../chunks/copy-area.md), DESCRIBE, PING, SHOW CONNECTIONS, CANCEL and KILL CONNECTION. Reads need READ on the table and writes need WRITE.
A READ ONLY transaction refuses every SET, DELETE, COPY and MOVE and also runs SCAN CHUNKS without SINCE. Its pages list the chunks populated at the snapshot and report the snapshot's revision as `position`.

The first statement after BEGIN captures a snapshot of the tables the session can read. PING, DESCRIBE and EXPLAIN count, SHOW CONNECTIONS, CANCEL and KILL CONNECTION do not. Each table has its own revision in the snapshot, and DESCRIBE reports it.
A transaction uses either tables that are not sharded or [one range](../tables/range-statements.md#transactions) of sharded tables.
A table that was unavailable at that moment returns its error when a statement uses it.
DROP TABLE, SWAP TABLES and ALTER TABLE … RENAME TO wait for a running COMMIT on the affected tables. If the catalog change happens first, COMMIT reports `CONFLICT reason=table_changed`.

A COMMIT with writes checks what the transaction depends on:

- GET BLOCK, SET BLOCK and DELETE BLOCK depend on the block's presence and exact stored values, including floating-point bit patterns. Edits of different blocks in one chunk can both commit, and a block restored to its original state passes.
- GET CHUNK, SET CHUNK, SET CHUNKS, GET AREA, GET BLOCKS, AGGREGATE, area writes, COPY, MOVE and expressions that read chunk columns depend on the revision of every chunk they cover.
- A failed IF condition still depends on what it read.

An IF condition, a value computed from the block, RETURNING and [GET BLOCKS by value](../blocks/block-value-lookups.md) see the transaction's pending changes. CONDITION_FAILED leaves the transaction open. [Expressions](../expressions/expressions.md#in-writes)
RETURNING and GET BLOCK WITH VERSION return a null version for a chunk the transaction wrote, since its version is known only at COMMIT.
A write with [PUBLISH](../blocks/publish.md#publish) stages its message, and COMMIT publishes it in that table's change. A transaction publishes at most one message, and it then commits even when it changes nothing.
A write with an explicit TAG must repeat the tag chosen by BEGIN. A write inside a transaction takes no ID.
To write several tables, the directory needs the `commit_groups` feature, which new directories enable.

A statement error leaves the transaction open without applying the failed statement. So does a statement stopped by CANCEL or a timeout. A COMMIT that has started ends the transaction even if it reports an error.
A conflict on a statement repeats until ROLLBACK or COMMIT closes the transaction. The CLI rolls it back automatically.
ROLLBACK without an open transaction succeeds. COMMIT without one fails. Closing the connection rolls back its transaction.
COMMIT is durable in every [durability](../../durability/write-acknowledgements.md) mode. Earlier relaxed writes that supplied inputs can still be lost. Run FLUSH WAL after those writes and before BEGIN, or use synced durability on the input tables.

## Limits

The read and write limits count distinct chunks of each table across the transaction. A GET BLOCK that is cancelled or refused for its reply size does not count and adds no dependency.
See [Transactions](../../TRANSACTIONS.md#limits) for the duration, memory and history limits, and [Retry a transaction](../../TRANSACTION_RETRY.md) for a two-session conflict example.

[Transaction reference index](../TRANSACTION_STATEMENTS.md)
