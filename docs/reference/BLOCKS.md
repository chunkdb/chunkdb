# GET BLOCK, GET BLOCKS by point or value, SET BLOCK, DELETE BLOCK

You can read one or several grid cells and update or remove individual cells.
Run examples in the [CLI shell](../QUICK_START.md#2-connect-the-shell).

## Examples

These examples create `block_demo`; use a server where that table does not exist.

```cql docs-check session=main
CREATE TABLE block_demo (kind u8, name text(16) NULL) CHUNK 2 x 2
SET BLOCK 0 0 IN block_demo kind = 1, name = 'grass'
GET BLOCK 0 0 FROM block_demo
GET BLOCK 0 0 FROM block_demo COLUMNS name
DELETE BLOCK 0 0 FROM block_demo
GET BLOCK 0 0 FROM block_demo
```

```output
OK
1
kind = 1
name = 'grass'
name = 'grass'
2
NULL
```

## Syntax

```text
GET BLOCK x y [z] FROM table [COLUMNS column, ...] [WITH VERSION] [WITH SCHEMA]
GET BLOCKS (x y [z]) [, (x y [z]), ...] FROM table [COLUMNS column, ...] [WITH VERSION] [WITH SCHEMA]
SET BLOCK x y [z] IN table column = expression [, ...] [IF VERSION version | IF condition] [RETURNING [OLD | NEW] (* | column, ...)]
    [PUBLISH 'channel' message] [TAG $n]
DELETE BLOCK x y [z] FROM table [IF VERSION version | IF condition] [RETURNING [OLD] (* | column, ...)]
    [PUBLISH 'channel' message] [TAG $n]
```

## Arguments

- `x`, `y`, `z`: signed block coordinates, from -9223372036854775808 to 9223372036854775807.
- Supply exactly two coordinates for a two-dimensional table and three for a three-dimensional table, including when `z` is zero.
- `table`: the table containing the block.
- `COLUMNS`: returned columns, in your requested order; omitting it uses schema order.
- `WITH VERSION`: include the containing chunk's committed version with the row.
- `WITH SCHEMA`: include the table's schema version with the row.
- `column = expression`: values to change, each a value, a `$n` parameter or an [expression](EXPRESSIONS.md) such as `coins + $1`; unspecified columns of an existing block retain their values.
- `IF VERSION`: update only when the containing chunk still has this version, an integer or a `$n` u64 parameter; another block's change can invalidate it.
- `IF condition`: write only when the [condition](EXPRESSIONS.md) holds for the block as it is ([conditions](../CQL.md#conditions)); it is false when it is unknown (NULL).
- IF VERSION and IF condition exclude each other; `IF version = 3` tests a column named `version`.
- `RETURNING`: return the block with the write; `NEW`, SET's default, is the block after the write, and `OLD`, DELETE's default and only form, the block before it.
- RETURNING `*` returns every column in schema order, a list the named columns in your order; OLD or NEW right after RETURNING is the keyword, so `RETURNING NEW old` returns a column named `old`.
- `PUBLISH`: publish a message in the write's commit, see [Publish](#publish); `channel` is 1 to 63 bytes of `[a-z_][a-z0-9_.]*`, `message` a text or bytes value or a `$n` parameter.
- `TAG $n` supplies the commit's [write tag](../PROTOCOL.md#write-tags) as a parameter of 0 to 256 bytes.

## Returns

- GET: one `column = value` line per column, or `NULL` when the block is absent.
- SET and DELETE return the containing chunk's version after the statement. An unchanged write can return the existing version. Deleting from a never-written chunk returns zero if there is no PUBLISH.
- SET and DELETE with RETURNING: `applied`, `version` and `rows`, described below.
- Transaction writes without RETURNING encode null. The CLI shell prints `(applies at COMMIT)`.

WITH VERSION returns `[chunk_version, row_or_null]`; WITH SCHEMA returns `[schema_version, row_or_null]`.
Combining them returns `[chunk_version, schema_version, row_or_null]` in either clause order.
The metadata describes the returned row, including transaction snapshot reads.
Transaction-private modified chunks have null versions until COMMIT.

An absent block retains a version when its containing chunk retains a committed version.
Collection preserves an empty chunk's producing version and time in a tombstone.
Never-written chunks and chunks forgotten by [tombstone compaction](CHUNKS.md#tombstones) have null versions.
The schema version is present even when the row is absent.

With RETURNING, `applied` is false when IF VERSION or the IF condition refuses the write, which then changes nothing and returns no rows.
`version` is the chunk's version after the write, or its current version when refused. A refusal on a never-written chunk returns null. An applied no-op deletion from a never-written chunk returns zero. Inside a transaction it is the version in the transaction's view, null for a chunk the transaction wrote.
Each row is `[x, y, values...]`, with `z` after `y` in a three-dimensional table.
An OLD row exists only for a block present before the write; a NEW row holds the values a GET BLOCK reads after the write, including the defaults of a new block.
A NEW row holds a [DEFAULT COMMIT_TIME](TABLES.md#commit-time) column as the write stamps it; inside a transaction, where that time is known only at COMMIT, RETURNING NEW of such a column is refused with INVALID_ARGUMENT.
Other refusals, such as an unknown column or a value out of range, are errors as without RETURNING.

## Errors

| Error | When | What to do |
| --- | --- | --- |
| NO_TABLE | The table is absent or inaccessible. | Create it or request access. |
| PERMISSION_DENIED | You lack READ or WRITE. | Request the required right. |
| INVALID_ARGUMENT | A value, column, or required field is invalid, or a computed value is NULL for a column without NULL. | Check [Tables](TABLES.md) and [Expressions](EXPRESSIONS.md). |
| INVALID_ARGUMENT | You run SET BLOCK or DELETE BLOCK on a server started with `--read-only`. | Run it on a server started without `--read-only`. |
| VERSION_MISMATCH | Without RETURNING: another write changed the chunk. | Read it again and recompute your update. |
| CONDITION_FAILED | Without RETURNING: the IF condition is false or unknown; `current` is the chunk's version. | Read the block again and decide again. |
| OUT_OF_RANGE | A computed value does not fit its column, such as `coins - 3` below zero in a u16 column. | Change the expression or add a condition. |
| OUT_OF_RANGE | A GET BLOCK reply exceeds 67108864 encoded bytes. | Request fewer COLUMNS. |
| INVALID_ARGUMENT reason=follower | The destination is a follower. | Write on the primary. |
| OUT_OF_RANGE reason=returning_limit | The RETURNING rows exceed a bound; nothing changed. | Return fewer columns. |
| INVALID_ARGUMENT reason=feature_disabled | PUBLISH on a table without the `messages` feature. | Run `ENABLE FEATURE 'messages'`, see [Tables](TABLES.md#feature-activation). |
| INVALID_ARGUMENT | A second PUBLISH in one transaction, or a NULL message. | Publish one message per transaction. |
| SYNTAX | A message literal exceeds `max_message_bytes`. | Send a shorter message. |
| PROTOCOL `reason=parameter_frame_limit` | A message parameter frame exceeds `max_message_bytes` and the server closes the connection. | Reconnect and send a shorter message. |
| CONFLICT | Your transaction loses its snapshot. | Follow [Retry a transaction](../TRANSACTION_RETRY.md). |

## Notes

SET BLOCK must supply every REQUIRED block column when creating a block, even if it has a default. Other omitted columns take their default, then NULL if allowed, then zero or empty.
A REQUIRED chunk column without a default must be initialized by a complete chunk form or `SET CHUNK ... META` before the first block write.
Absent blocks differ from present blocks whose values are zero or NULL.
A rejected value changes nothing.

A chunk's version in an ordinary table is its producing commit revision or the table's name floor, whichever is higher.
A follower reports the primary's producing revision.
SWAP TABLES, ALTER TABLE ... RENAME TO or RESTORE TABLE can invalidate earlier versions even if the statement fails, so read the chunk again before retrying a conditional write.
Compare revisions only within the same table epoch, obtained from DESCRIBE.
IF VERSION still compares for equality; another chunk's write does not change this chunk's version.
GET BLOCK WITH VERSION returns null when no chunk version is retained. Use `IF NOT EXISTS` to test block absence.

A condition and computed values read the block with the write, so no other write comes between; see [Expressions in writes](EXPRESSIONS.md#in-writes).
RETURNING reads the block the same way, so it needs WRITE, which includes READ.

## Read several specified points

```text
GET BLOCKS (-3 4), (10 12), (8 9) FROM world COLUMNS kind WITH SCHEMA
```

The server returns an array with one entry per requested point in input order, keeping duplicates and using NULL for absent rows.
With VERSION, each entry is `[chunk_version, row_or_null]`, as for GET BLOCK.
With SCHEMA, the whole reply is `[schema_version, entries]`, including when every row is absent.
The coordinates are implicit in the entry order.
This form requires READ and supports up to 1024 points under the request-line limit.
The complete encoded reply, including metadata and framing, must fit `max_response_bytes` from HELLO.
A larger reply fails with `OUT_OF_RANGE reason=response_limit`. Send fewer points or columns.

Outside a transaction, the server reads each point independently, even within the same chunk.
Inside a transaction, the reads use its snapshot and see its private writes.
In a read-write transaction, each distinct containing chunk counts once toward the transaction's read limit and adds a whole-chunk dependency.
A cancelled or timed-out read leaves the read set unchanged.
For a rectangle, use [GET BLOCKS with TO](CHUNKS.md#syntax).
To edit a list of blocks within one chunk, use [SET CHUNK BLOCKS](CHUNKS.md#edit-several-blocks-in-one-chunk).

## Find blocks by value

```cql
GET BLOCKS FROM table WHERE condition [COLUMNS column, ...] [LIMIT n] [AFTER 'cursor'] [ALLOW SCAN]
```

The statement requires READ. Check HELLO for `block_value_lookup` before sending it. It returns a page of rows `[x, y(, z), values...]` for present blocks with coordinates in the signed 64-bit range. Values follow COLUMNS or table schema order. Options may appear in any order, once each.

```cql
CREATE INDEX by_kind ON terrain (kind)
GET BLOCKS FROM terrain WHERE kind = 1 AND height > 10 COLUMNS height LIMIT 100
```

Put the preferred indexed comparison first in a top-level AND. The first usable conjunct chooses one [fixed-width index](TABLES.md#secondary-indexes). A bare block column compared with a literal or binary parameter by `=`, `<`, `<=`, `>` or `>=` qualifies on either side. A bare column also qualifies with BETWEEN, IN, or IS NOT NULL. Bool and bits columns support equality, IN and IS NOT NULL. IS NOT NULL on a float column needs a scan or another usable conjunct because it can match NaN. Null or NaN operands cannot match equality or an ordered comparison. The server checks the complete condition on candidates, including other AND terms and any nested OR.

An OR or NOT around the whole condition, IS NULL, `<>`, and computations on the indexed operand do not select an index. A condition with potentially failing integer arithmetic uses a scan so it reports evaluation errors even on rows an index would skip. ALLOW SCAN permits the fallback wherever a usable index is absent. The server still chooses an eligible index. Transactions use a scan of their snapshot and any staged writes. A server opened read-only also needs ALLOW SCAN for this form.

The reply has `rows`, `more` and `after`. LIMIT counts rows, defaults to 1024, and accepts 1 through 1024. An indexed page examines up to 4096 candidate positions and performs up to 64 chunk reads. A scanned page examines up to 4096 block slots across up to 64 chunks. Indexed pages order by index key, chunk coordinates, then local block index. Scans order by chunk coordinates, then local block index. This is the order of slots within a chunk, with local x varying fastest, then y, then z. Continue with the returned `after` as a quoted string while `more` is true, even if `rows` is empty. Reuse the same filter and parameters. Outside a transaction, each request sees its own current read state.

An indexed continuation requires a usable plan on the same index slot and column. A replacement in that slot with the same key ordering can continue the lookup. If the plan is unavailable, restart the lookup with ALLOW SCAN to permit a scan. A scan continuation keeps its scan order and still requires ALLOW SCAN. Read-write transactions record the scanned chunks as whole-chunk reads.

| Error | When |
| --- | --- |
| `INVALID_ARGUMENT reason=no_index` | WHERE cannot use an index and a scan needs ALLOW SCAN. The error names the condition's columns. |
| `INVALID_ARGUMENT reason=index_unavailable` | A matching index cannot serve the query, or an indexed cursor cannot continue on its plan. |
| `BUSY reason=index_changed` or `reason=index_resource` | The index changed during recheck or file resources were temporarily exhausted. Retry the same page. |
| `OUT_OF_RANGE reason=response_limit` | A row or the framing it needs exceeds the response byte limit. A lone row can use a terminal page if bounded lookahead finds no next match. Request fewer columns. |

## Publish

PUBLISH adds an application message to the write's commit, and the [change feed](../CHANGE_FEED.md) delivers it in that commit's change.

```text
SET BLOCK 4 2 IN orders status = 2 PUBLISH 'orders.paid' $1
```

- The reply is the write's usual reply.
- A write that publishes always commits: when the block already holds these values, it still takes a new version, and its change has no blocks.
- A refused IF VERSION or IF condition publishes nothing.
- Inside a transaction the write stages the message and COMMIT publishes it with the transaction's one change; a transaction publishes at most one message.
- A watch with AREA receives the message only when it receives the change, that is when the change keeps a block or chunk change in its areas.

## Limits

Value bounds follow the table's column types and `var_max_chunk_bytes`.
RETURNING produces at most one row for a block write. HELLO reports `limits.max_returning_rows` (65536) and `max_response_bytes`. A row that exceeds either reply bound causes `OUT_OF_RANGE reason=returning_limit` and leaves the write unapplied.
A message has at most `limits.max_message_bytes` (16384) bytes, reported by HELLO. The same syntax and limits apply to SET CHUNK.
See [Transactions](../TRANSACTIONS.md#limits) for transaction bounds and [Protocol](../PROTOCOL.md#parameters) for parameter bounds.
