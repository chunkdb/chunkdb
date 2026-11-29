# BEGIN, COMMIT, ROLLBACK

You can read several tables at one snapshot and commit changes to the chunks of one table together.
Use the [CLI shell](../QUICK_START.md#2-connect-the-shell), because a transaction belongs to one connection.

## Examples

These examples create `transfer_demo`; use a server where that table does not exist.

```cql docs-check session=main
CREATE TABLE transfer_demo (gold u16) CHUNK 2 x 2
BEGIN
SET BLOCK 0 0 IN transfer_demo gold = 90
SET BLOCK 2 0 IN transfer_demo gold = 110
GET BLOCK 0 0 FROM transfer_demo
COMMIT
BEGIN
ROLLBACK
```

```output
OK
OK
(applies at COMMIT)
(applies at COMMIT)
gold = 90
1
OK
OK
```

A read-only transaction scans and aggregates the whole table at one snapshot:

```cql docs-check session=main
BEGIN READ ONLY
AGGREGATE AREA 0 0 TO 1 0 FROM transfer_demo SUM(gold)
SCAN CHUNKS FROM transfer_demo
COMMIT
```

```output
OK
sum(gold) = 200
chunks:
  1) [0, 0, 1]
  2) [1, 0, 1]
more = false
epoch = <epoch>
position = 1
retained_deletion_floor = 0
(nothing written)
```

## Syntax

```text
BEGIN [READ ONLY | TAG $n]
COMMIT
ROLLBACK
```

## Arguments

- `READ ONLY`: the transaction only reads, keeps no read set and may run SCAN CHUNKS.
- `TAG $n` sets the transaction's [write tag](../PROTOCOL.md#write-tags) to a parameter of 0 to 256 bytes. Plain BEGIN uses the HELLO default if supplied.

The first executable statement after BEGIN, including PING or DESCRIBE, captures a snapshot of the tables the session can read.
Each table has its own revision in that snapshot. A later statement uses the revision captured for its table.
DESCRIBE can inspect schema without choosing the write table or adding a chunk read dependency.
A table unavailable at that cut keeps its capture error. The server reports the error when an authorized statement uses that table.
SHOW CONNECTIONS, CANCEL and KILL CONNECTION can run without capturing a snapshot.
The first staged write selects the only table the transaction can write.

## Returns

- BEGIN and ROLLBACK: `OK`.
- Writes before COMMIT encode null unless they use RETURNING. The CLI prints the null as `(applies at COMMIT)`.
- COMMIT with writes: one version shared by every changed chunk.
- A successful COMMIT that publishes no changes encodes null, printed as `(nothing written)` in the CLI shell. A READ ONLY COMMIT also encodes null.

## Errors

| Error | When | What to do |
| --- | --- | --- |
| CONFLICT reason=chunk_changed | A COMMIT with writes finds a block that differs from its snapshot or a newer revision for a whole-chunk dependency on a participating table. | ROLLBACK, then retry from BEGIN. |
| CONFLICT reason=table_changed | A statement tries to use a table absent from the snapshot or a table that has since been replaced or reopened. COMMIT also checks the tables you used. | ROLLBACK, refresh schema, and retry. |
| CONFLICT reason=duration | Duration from BEGIN exceeds the configured limit. After capture, the next executable statement past the limit reports it, including PING and DESCRIBE. HELLO does not run the transaction. SHOW CONNECTIONS, CANCEL and KILL CONNECTION return their own reply even if they end an expired transaction. The statement after them reports the conflict. | ROLLBACK and shorten the transaction. |
| CONFLICT reason=history_limit | Earlier chunk states exceed the history budget. | ROLLBACK and retry promptly. |
| INVALID_ARGUMENT | You use a prohibited statement, IF VERSION, IF ABSENT, NOW() in a write, or exceed write/read limits. | Correct the statement or reduce the transaction. |
| INVALID_ARGUMENT | You write inside a READ ONLY transaction, or run SCAN CHUNKS SINCE inside a transaction. | COMMIT or ROLLBACK first. |
| INVALID_ARGUMENT | You run BEGIN on a server started with `--read-only`. | Run the transaction on a server started without `--read-only`. |
| PERMISSION_DENIED | You lose a required right; COMMIT checks WRITE again. | Request access or ROLLBACK. |
| CONFLICT reason=snapshot_busy | The table was busy or its revision advanced during capture. | ROLLBACK, then retry from BEGIN. |
| INVALID_ARGUMENT | You try to write to a second table. | Stage writes in one table per transaction. |
| INVALID_ARGUMENT | Snapshot bookkeeping exceeds the per-transaction or server-wide byte limit. | Check the configured limits or try again when there is capacity. |
| OUTCOME_UNKNOWN stage=transaction_commit_sync | COMMIT made its decision visible and could not confirm its durability. The table refuses later writes, including writers waiting on changed chunks. | Run RECOVER TABLE or restart the writer, then check whether the transaction applied before retrying. |

## Notes

Allowed statements are GET BLOCK, GET CHUNK, GET AREA, GET BLOCKS, AGGREGATE, SET BLOCK, DELETE BLOCK, SET CHUNK, DESCRIBE, PING, SHOW CONNECTIONS, CANCEL and KILL CONNECTION, plus COMMIT and ROLLBACK.
A READ ONLY transaction refuses SET BLOCK, DELETE BLOCK and SET CHUNK and also allows SCAN CHUNKS without SINCE.
Its SCAN CHUNKS pages, with or without WHERE and WITH DATA, list the chunks populated at the snapshot, also those emptied since, and report the snapshot's revision as `position`.
GET BLOCKS by value requires ALLOW SCAN inside transactions. This also applies to rectangular filters covering more than 16 chunks on a connection that opted in with `block_value_lookup=true`. The scan uses the snapshot and sees staged writes. SCAN CHUNKS checks the snapshot even for an empty page. GET AREA, GET BLOCKS and AGGREGATE check it even when they read only staged writes or the area cursor has no cells left. An expired or evicted snapshot returns a conflict.
COMMIT checks the identities and snapshot registrations of the tables used by a READ ONLY transaction. It keeps no chunk read set, and `--txn-max-read-chunks` does not apply.
DROP TABLE, SWAP TABLES and ALTER TABLE … RENAME TO wait for a COMMIT that has already admitted the affected tables. If the catalog change happens first, COMMIT reports `CONFLICT reason=table_changed` for an affected table the transaction used.
DESCRIBE inside a transaction reports the snapshot revision for its table as metadata. COMMIT checks the table identity and snapshot registration. It validates data through the transaction's block and whole-chunk dependencies.
Ordinary statement errors leave the transaction open without applying the failed statement.
A write with an explicit tag must match the tag chosen by BEGIN. A mismatch, including supplying an empty tag when BEGIN chose no tag, receives INVALID_ARGUMENT.
CANCEL and a statement timeout can stop a running statement before its decision. An ordinary statement stop leaves the transaction open. Once COMMIT takes ownership of the transaction, it closes the transaction even if it reports an error.
An IF condition of SET BLOCK or DELETE BLOCK, a value computed from the block, and RETURNING observe the block in the transaction's view. CONDITION_FAILED leaves the transaction open. [Expressions](EXPRESSIONS.md#in-writes)
Block reads and writes depend on the block's original presence and exact stored values. Disjoint edits in one chunk can both commit.
Changing a block and restoring its original presence and values, including floating-point bit patterns, passes that check.
GET CHUNK, SET CHUNK, GET AREA, GET BLOCKS, AGGREGATE, and expressions that read chunk columns make the affected chunks depend on their snapshot producing revisions. Pending block edits in those chunks remain visible to the transaction.
Adding a block to a never-written chunk and deleting it before COMMIT can still produce an empty chunk at the commit revision.
A failed block condition can retain an observation of the block. A condition or expression that reads chunk columns can register a whole-chunk dependency before a write limit refuses the write. Changes to those dependencies can make COMMIT with staged writes conflict.
RETURNING answers a null `version` for a chunk the transaction wrote, since its version is known only at COMMIT.
A write with [PUBLISH](BLOCKS.md#publish) stages its message, and COMMIT publishes it in the transaction's change; a second PUBLISH is refused and leaves the transaction open, and a transaction that publishes commits even when it changes nothing.
A conflict ends its work and writes nothing.
The connection keeps returning that conflict until ROLLBACK or COMMIT closes it; SHOW CONNECTIONS, CANCEL and KILL CONNECTION still return their own reply.

The CLI automatically rolls back a statement conflict; direct clients must clear the conflict themselves.
ROLLBACK without an open transaction succeeds; COMMIT without one fails.
Closing the connection rolls back its transaction.
COMMIT is durable in every [Durability](../DURABILITY_CONTRACT.md) mode.
Earlier relaxed writes that supplied inputs can still be lost. Run FLUSH WAL after those input writes and before BEGIN, or use synced durability on the input tables.

## Limits

The read bound counts distinct table and chunk-coordinate pairs. See [Transactions](../TRANSACTIONS.md#limits) for duration, memory and history bounds.
Use [Retry a transaction](../TRANSACTION_RETRY.md) for a two-session conflict example.
