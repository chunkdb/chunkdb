# Single-block statements

## Syntax

```text
GET BLOCK x y [z] FROM table [COLUMNS column, ...] [WITH VERSION] [WITH SCHEMA]
GET BLOCKS (x y [z]) [, (x y [z]), ...] FROM table [COLUMNS column, ...] [WITH VERSION] [WITH SCHEMA]
SET BLOCK x y [z] IN table column = expression [, ...] [IF VERSION version | IF condition] [RETURNING [OLD | NEW] (* | column, ...)]
    [PUBLISH 'channel' message] [TAG $n] [ID $n]
DELETE BLOCK x y [z] FROM table [IF VERSION version | IF condition] [RETURNING [OLD] (* | column, ...)]
    [PUBLISH 'channel' message] [TAG $n] [ID $n]
```

## Arguments

- `x`, `y`, `z`: signed block coordinates, from -9223372036854775808 to 9223372036854775807.
- Supply exactly two coordinates for a two-dimensional table and three for a three-dimensional table, including when `z` is zero.
- `table`: the table containing the block.
- `COLUMNS`: returned columns, in your requested order; omitting it uses schema order.
- `WITH VERSION`: include the containing chunk's committed version with the row.
- `WITH SCHEMA`: include the table's schema version with the row.
- Assign a literal, `$n` parameter or [expression](../expressions/expressions.md) to each named column. Omitted columns of an existing block retain their values except for [commit-time stamps](../tables/commit-time.md).
- `IF VERSION`: update only when the containing chunk still has this version, an integer or a `$n` u64 parameter; another block's change can invalidate it.
- `IF condition`: write only when the [condition](../expressions/expressions.md) holds for the block as it is ([conditions](../../cql/conditions.md#conditions)); it is false when it is unknown (NULL).
- IF VERSION and IF condition exclude each other; `IF version = 3` tests a column named `version`.
- `RETURNING`: return the block with the write; `NEW`, SET's default, is the block after the write, and `OLD`, DELETE's default and only form, the block before it.
- RETURNING `*` returns every block column in schema order. A column list preserves your order. OLD and NEW immediately after RETURNING are keywords, so `RETURNING NEW old` returns a column named `old`.
- `PUBLISH`: publish a message in the write's commit, see [Publish](publish.md#publish); `channel` is 1 to 63 bytes of `[a-z_][a-z0-9_.]*`, `message` a text or bytes value or a `$n` parameter.
- `TAG $n` supplies the commit's [write tag](../../protocol/write-tags.md#write-tags) as a parameter of 0 to 256 bytes.
- `ID $n` lets you send the write again safely: a repeat returns the first revision without writing. See [Request IDs](../../protocol/request-ids.md).

## Returns

- GET BLOCK returns a row or null. The CLI prints `column = value` lines or `NULL`. [Point-list GET BLOCKS](point-list-reads.md) returns one entry per point in request order.
- SET and DELETE return the containing chunk's version after the statement. An unchanged write can return the existing version. Deleting from a never-written chunk returns zero if there is no PUBLISH.
- SET and DELETE with RETURNING: `applied`, `version` and `rows`, described below.
- Transaction writes without RETURNING encode null. The CLI shell prints `(applies at COMMIT)`.

For GET BLOCK, WITH VERSION returns `[chunk_version, row_or_null]` and WITH SCHEMA returns `[schema_version, row_or_null]`.

Combining them returns `[chunk_version, schema_version, row_or_null]` in either clause order.
The metadata describes the returned row, including transaction snapshot reads.
Transaction-private modified chunks have null versions until COMMIT.

An absent block retains a version when its containing chunk retains a committed version.
Collection preserves an empty chunk's producing version and time in a tombstone.
Never-written chunks and chunks forgotten by [tombstone compaction](../chunks/tombstones.md#tombstones) have null versions.
The schema version is present even when the row is absent.

With RETURNING, `applied` is false when IF VERSION or the IF condition refuses the write, which then changes nothing and returns no rows.

`version` is the chunk's version after the write, or its current version when refused. A refusal on a never-written chunk returns null. Inside a transaction it is the version in the transaction's view, null for a chunk the transaction wrote.

Each row is `[x, y, values...]`, with `z` after `y` in a three-dimensional table.
An OLD row exists only for a block present before the write; a NEW row holds the values a GET BLOCK reads after the write, including the defaults of a new block.
A NEW row holds a [DEFAULT COMMIT_TIME](../tables/commit-time.md#commit-time) column as the write stamps it; inside a transaction, where that time is known only at COMMIT, RETURNING NEW of such a column is refused with INVALID_ARGUMENT.
Other refusals, such as an unknown column or a value out of range, are errors as without RETURNING.

## Notes

SET BLOCK must supply every REQUIRED block column when creating a block, even if it has a default. Other omitted columns take their default, then NULL if allowed, then zero or empty.
A REQUIRED chunk column without a default must be initialized by a complete chunk form or `SET CHUNK ... META` before the first block write.
Absent blocks differ from present blocks whose values are zero or NULL.
A rejected value changes nothing.

A chunk's version in an ordinary table is its producing commit revision or the table's name floor, whichever is higher.
A follower reports the primary's producing revision.
SWAP TABLES, ALTER TABLE ... RENAME TO or RESTORE TABLE can invalidate earlier versions even if the statement fails, so read the chunk again before retrying a conditional write.
Compare revisions only within the same table epoch, obtained from DESCRIBE.

IF VERSION compares for equality outside transactions. Inside a transaction use an IF condition on the block.

In a GET BLOCK WITH VERSION reply, the version element is null when no chunk version is retained. Use `IF NOT EXISTS` to test block absence.

A condition and computed values read the block with the write, so no other write comes between; see [Expressions in writes](../expressions/expressions.md#in-writes).
RETURNING reads the block the same way, so it needs WRITE, which includes READ.

## Limits

Value bounds follow the table's column types and `var_max_chunk_bytes`.
GET BLOCK has a fixed 64 MiB reply limit. A larger reply returns OUT_OF_RANGE.
RETURNING produces at most one row for a block write. HELLO reports `limits.max_returning_rows` (65536) and `max_response_bytes`. A row that exceeds either reply bound causes `OUT_OF_RANGE reason=returning_limit` and leaves the write unapplied.
For both GET BLOCK and RETURNING, the byte limit includes framing and every occurrence of a repeated column.
A message has at most `limits.max_message_bytes` (16384) bytes, reported by HELLO. The same syntax and limits apply to SET CHUNK.
See [Transactions](../../TRANSACTIONS.md#limits) for transaction bounds and [Protocol](../../protocol/parameters.md#parameters) for parameter bounds.

[Block reference index](../BLOCKS.md)
