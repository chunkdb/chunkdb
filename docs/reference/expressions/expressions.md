# Expression syntax and writes

## Syntax

```text
SET BLOCK x y [z] IN table column = value [, ...] [IF VERSION version | IF condition] [RETURNING [OLD | NEW] (* | column, ...)] [PUBLISH 'channel' message] [TAG $n] [ID $n]
DELETE BLOCK x y [z] FROM table [IF VERSION version | IF condition] [RETURNING [OLD] (* | column, ...)] [PUBLISH 'channel' message] [TAG $n] [ID $n]
```

A `value` and a `condition` follow [Conditions](../../cql/conditions.md#conditions). The same condition rules apply to WHERE in GET AREA, GET BLOCKS, AGGREGATE and SCAN CHUNKS. See [Blocks](../blocks/publish.md#publish) for PUBLISH.

[Area writes](../chunks/area-writes.md) use the same expressions with WHERE. Each false or unknown result skips that position. The IF and RETURNING rules below apply to single-block writes.

## In writes

A statement whose values are all single values or parameters writes as without expressions; one computed value makes every value an expression.
The condition and every value read the block once, under the lock of the write, so no other write comes between the read and the write.
All values read the block as it was before the statement: `a = b, b = a` swaps two columns.
A refused statement changes nothing and produces no feed change.

- A false or unknown condition without RETURNING answers `CONDITION_FAILED current=<version> reason=condition_failed`. `current` is zero when the chunk has no version.
- A computed result outside its column's range returns OUT_OF_RANGE. Integers never wrap or clamp. Floats round to nearest on assignment to f32. A simple literal can fail validation with INVALID_ARGUMENT, for example a negative value assigned to an unsigned column.
- NULL for a column without NULL is INVALID_ARGUMENT; count from an absent block with `COALESCE(count, 0) + 1`.
- A float is never assigned to an integer column.
- `IF NOT EXISTS` writes only a new block, and `DELETE ... IF EXISTS AND ...` deletes only a present block.
- IF VERSION combines with computed values but not with a condition.
- A condition, like any write, needs WRITE on the table, which includes READ.
- [RETURNING](../blocks/block-statements.md#returns) reads the block under the same lock: OLD is the block the condition saw, NEW the block the write leaves.
- With RETURNING, a false or unknown condition or an IF VERSION mismatch answers `applied` false with the chunk's version and no rows instead of an error.

Inside a transaction, the condition and values read the transaction's view, including its own earlier writes.
A condition, a value computed from the block, or RETURNING observes its block for COMMIT. An expression that reads a chunk column also depends on the chunk's snapshot revision.
A false condition keeps its read dependency. A RETURNING response refused by its row or byte limit leaves the transaction's read and write dependencies as they were.
A refused statement leaves the transaction open and takes none of its write room; `NOW()` is refused there, since the commit time is known only at COMMIT.

[Expression reference index](../EXPRESSIONS.md)
