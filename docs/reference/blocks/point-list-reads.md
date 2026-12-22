# Read several specified points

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
For a rectangle, use [GET BLOCKS with TO](../chunks/chunk-statements.md#syntax).
To edit a list of blocks within one chunk, use [SET CHUNK BLOCKS](../chunks/block-edits.md#edit-several-blocks-in-one-chunk).

[Block reference index](../BLOCKS.md)
