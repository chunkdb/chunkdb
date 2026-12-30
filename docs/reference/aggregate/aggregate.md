# Aggregate statements

## Syntax

```text
AGGREGATE CHUNK cx cy [cz] FROM table function, ... [WHERE condition] [BY CHUNK]
AGGREGATE AREA cx0 cy0 [cz0] TO cx1 cy1 [cz1] FROM table function, ... [WHERE condition] [BY CHUNK]
AGGREGATE AREA AROUND cx cy [cz] RADIUS radius [WITHIN cx0 cy0 [cz0] TO cx1 cy1 [cz1]] FROM table function, ... [WHERE condition] [BY CHUNK]
AGGREGATE BLOCKS x0 y0 [z0] TO x1 y1 [z1] FROM table function, ... [WHERE condition] [BY CHUNK]
```

A function is `COUNT(*)`, `COUNT(column)`, `SUM(column)`, `MIN(column)`, `MAX(column)` or `AVG(column)`.

## Arguments

- `CHUNK`, `AREA`, `TO`, `AROUND`, `RADIUS`, `WITHIN`: the chunks, with chunk coordinates as in [GET CHUNK and GET AREA](../chunks/chunk-statements.md#arguments).
- `BLOCKS`: only the blocks from one corner to the other, in block coordinates, as in [GET BLOCKS](../chunks/chunk-statements.md#arguments).
- `COUNT(*)`: the present blocks.
- `COUNT(column)`: the present blocks whose value in this block column is not NULL. The column has any type.
- `SUM`, `MIN`, `MAX`, `AVG`: a block column of an integer (`uN`, `iN`) or float (`f32`, `f64`) type.
- Each function and argument combination appears at most once. For example, `SUM(a), SUM(b)` is valid.
- WHERE and BY CHUNK may appear in either order, once each.
- `WHERE`: a [condition](../../cql/conditions.md#conditions); only present blocks for which it is true count, and a block where it is false or NULL is skipped.
- `BY CHUNK`: one result row per chunk instead of one result for all chunks.

## Returns

- Without BY CHUNK: a map from each function's lowercase name, such as `count(*)` or `sum(height)`, to its result, in the order of the functions.
- BY CHUNK: rows `[cx, cy(, cz), results...]` in coordinate order, one for each chunk with a present block that matches WHERE, with results in the order of the functions.
- COUNT: the number of blocks, zero when there is none.
- SUM, MIN, MAX and AVG skip NULL values and return NULL when no present block has a value.
- Integer SUM: the exact sum, an integer within the signed int64 range and a big number outside it.
- Integer MIN and MAX: the value, a big number for a u64 value above the signed int64 range.
- Integer AVG: a double, the exact sum and the count, each rounded to f64, divided in f64.
- Float SUM and AVG: a double, adding the values as f64 in coordinate order of the chunks and block index order within a chunk; a NaN, or infinities of both signs, give NaN.
- Float MIN and MAX use the RESP double type, with f32 values printed at f32 precision. NaN orders above every other value.

## Limits

A selector covers at most `--max-area-chunks` requested chunk cells, 4096 by default, empty cells included; HELLO reports the value as `max_area_chunks`.
AGGREGATE has no pages: split a larger area and combine COUNT, SUM, MIN and MAX of the parts in your client. The average of a column is its SUM divided by its COUNT(column). WITHIN splits a round area.
The reply is at most `--max-area-response-bytes`, 67108864 bytes by default.
CANCEL, KILL CONNECTION and statement timeouts stop AGGREGATE between chunks and within large chunks.
WHERE decodes the columns it names for every present block, so it costs more than an aggregate without it.

## Notes

Outside a transaction, each chunk is read as it is when AGGREGATE reaches it, so writes during the statement can be counted in some chunks and not in others.
Inside a [transaction](../../TRANSACTIONS.md), AGGREGATE reads the transaction's snapshot and its own writes, and every requested chunk cell joins its read set, as with GET AREA.
With WHERE, every requested cell still joins the read set, because a write to any block can change which blocks match.
A [BEGIN READ ONLY](../transactions/transaction-statements.md) transaction reads its snapshot without a read set, so `--txn-max-read-chunks` does not bound it.
A server started with `--read-only` runs AGGREGATE, with or without WHERE.

[Aggregate reference index](../AGGREGATE.md)
