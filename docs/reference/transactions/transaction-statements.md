# Transaction statements

## Syntax

```text
BEGIN [READ ONLY | [TAG $n] [ID $n]]
COMMIT
ROLLBACK
SHOW COMMIT $1
```

## Arguments

- `READ ONLY`: the transaction only reads, keeps no read set and may run SCAN CHUNKS.
- `TAG $n` sets the transaction's [write tag](../../protocol/write-tags.md#write-tags) to a parameter of 0 to 256 bytes. Plain BEGIN uses the HELLO default if supplied.
- `ID $n` lets you send the whole transaction again after a lost reply: COMMIT applies it once and answers a repeat with the first result. See [Request IDs](../../protocol/request-ids.md).
- `SHOW COMMIT $1` looks up the result of a write or transaction with that ID.

The first executable statement after BEGIN, including PING or DESCRIBE, captures a snapshot of the tables the session can read.
Each table has its own revision in that snapshot. A later statement uses the revision captured for its table.
DESCRIBE can inspect schema without adding a chunk read dependency.
A table unavailable at that cut keeps its capture error. The server reports the error when an authorized statement uses that table.
SHOW CONNECTIONS, CANCEL and KILL CONNECTION can run without capturing a snapshot.
To write several tables, use an exclusive writer with `commit_groups` enabled and WAL archiving off.

## Returns

- BEGIN and ROLLBACK: `OK`.
- Writes before COMMIT encode null unless they use RETURNING. Area writes and SET CHUNKS return their [map](../../protocol/area-writes.md) with null `versions`. The CLI prints the null as `(applies at COMMIT)`.
- COMMIT with writes in one table returns one revision shared by every changed chunk. With BEGIN ID it returns the map of a multi-table group.
- COMMIT that publishes a multi-table group returns a [map](../../protocol/transactions.md) with a directory transaction ID (`txn`) and per-table revisions (`versions`). Unchanged write tables have null revisions. SHOW STATUS reports the most recently committed `txn`.
- A successful COMMIT that publishes no changes encodes null, printed as `(nothing written)` in the CLI shell. A READ ONLY COMMIT also encodes null.
- SHOW COMMIT: a map with `txn`, `versions` and `durability`, or null for an ID without a known commit. It does not run inside a transaction.

## Notes

Allowed statements are GET BLOCK, GET CHUNK, GET AREA, GET BLOCKS, AGGREGATE, SET BLOCK, DELETE BLOCK, SET CHUNK, SET CHUNKS, [SET and DELETE over an area](../chunks/area-writes.md), DESCRIBE, PING, SHOW CONNECTIONS, CANCEL and KILL CONNECTION, plus COMMIT and ROLLBACK.
A READ ONLY transaction refuses every SET and DELETE and also allows SCAN CHUNKS without SINCE.
Its SCAN CHUNKS pages, with or without WHERE and WITH DATA, list the chunks populated at the snapshot, also those emptied since, and report the snapshot's revision as `position`.
[GET BLOCKS by value](../blocks/block-value-lookups.md) and opted-in rectangular filters can use an index inside a transaction. Both plans use the snapshot and see staged writes and deletes. ALLOW SCAN permits a scan when an index is unavailable.
Each table statement checks its snapshot, including GET CHUNK and SET CHUNK on private copies and queries that return an empty page. An expired or evicted snapshot returns a conflict.
COMMIT checks the identities and snapshot registrations of the tables used by a READ ONLY transaction. It keeps no chunk read set, and `--txn-max-read-chunks` does not apply.
DROP TABLE, SWAP TABLES and ALTER TABLE … RENAME TO wait for a COMMIT that has already admitted the affected tables. If the catalog change happens first, COMMIT reports `CONFLICT reason=table_changed` for an affected table the transaction used.
DESCRIBE inside a transaction reports the snapshot revision for its table as metadata. COMMIT checks the table identity and snapshot registration. It validates data through the transaction's block and whole-chunk dependencies.
Ordinary statement errors leave the transaction open without applying the failed statement.
A write with an explicit tag must match the tag chosen by BEGIN. A mismatch, including supplying an empty tag when BEGIN chose no tag, receives INVALID_ARGUMENT.
CANCEL and a statement timeout can stop a running statement before its decision. An ordinary statement stop leaves the transaction open. Once COMMIT takes ownership of the transaction, it closes the transaction even if it reports an error.
An IF condition of SET BLOCK or DELETE BLOCK, a value computed from the block, and RETURNING observe the block in the transaction's view. CONDITION_FAILED leaves the transaction open. [Expressions](../expressions/expressions.md#in-writes)
Block reads and writes depend on the block's original presence and exact stored values. Disjoint edits in one chunk can both commit.
Changing a block and restoring its original presence and values, including floating-point bit patterns, passes that check.
GET CHUNK, SET CHUNK, SET CHUNKS, GET AREA, GET BLOCKS, AGGREGATE, area writes, and expressions that read chunk columns make the affected chunks depend on their snapshot producing revisions. Pending block edits in those chunks remain visible to the transaction.
Adding a block to a never-written chunk and deleting it before COMMIT can still produce an empty chunk at the commit revision.
A failed block condition can retain an observation of the block. A condition or expression that reads chunk columns can register a whole-chunk dependency before a write limit refuses the write. Changes to those dependencies can make COMMIT with staged writes conflict.
RETURNING answers a null `version` for a chunk the transaction wrote, since its version is known only at COMMIT.
A write with [PUBLISH](../blocks/publish.md#publish) stages its message, and COMMIT publishes it in that table's change; a second PUBLISH is refused and leaves the transaction open, and a transaction that publishes commits even when it changes nothing.
A conflict ends its work and writes nothing.
The connection keeps returning that conflict until ROLLBACK or COMMIT closes it; SHOW CONNECTIONS, CANCEL and KILL CONNECTION still return their own reply.

The CLI automatically rolls back a statement conflict; direct clients must clear the conflict themselves.
ROLLBACK without an open transaction succeeds; COMMIT without one fails.
Closing the connection rolls back its transaction.
COMMIT is durable in every [Durability](../../durability/write-acknowledgements.md) mode.
Earlier relaxed writes that supplied inputs can still be lost. Run FLUSH WAL after those input writes and before BEGIN, or use synced durability on the input tables.

## Limits

The read and write bounds count distinct table and chunk-coordinate pairs across all tables. A cancelled GET BLOCK or one refused for reply size consumes no read slot and adds no COMMIT dependency.
The lifetime starts at BEGIN. COMMIT after expiry returns `CONFLICT reason=duration` even if no snapshot was taken. ROLLBACK still succeeds. See [Transactions](../../TRANSACTIONS.md#limits) for duration, memory and history bounds.
Use [Retry a transaction](../../TRANSACTION_RETRY.md) for a two-session conflict example.

[Transaction reference index](../TRANSACTION_STATEMENTS.md)
