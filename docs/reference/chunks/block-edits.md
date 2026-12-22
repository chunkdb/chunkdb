# Edit several blocks in one chunk

```text
SET CHUNK 0 0 IN world BLOCKS (SET 0 0 kind = 3), (SET 1 0 kind = 5), (DELETE 0 1)
```

Each edit uses global block coordinates and must name a distinct block in the specified chunk.

SET assigns literal or parameter values to named block columns. Omitted values follow the [SET BLOCK rules](../blocks/block-statements.md#notes), including [commit-time stamps](../tables/commit-time.md).

DELETE clears the block and its values.
The edits use the same block checks and variable-byte limits as individual edits, in list order.

Other blocks and chunk columns stay as they were. Initialize any REQUIRED chunk column without a default before the first BLOCKS write.

The statement requires WRITE and accepts 1 to 1024 edits under the request-line limit.
If a condition or validation fails, the whole edit list is refused.
A successful write outside a transaction returns one chunk version and a changing batch makes one commit.
An unconditional batch uses the table's ordinary durability mode. With IF it follows the conditional chunk-write path.
Outside a transaction, an unchanged batch retains the existing version unless it publishes a message. A first accepted batch establishes a version, including one that only deletes absent blocks.
In a read-write transaction the reply is NULL and the batch stages a chunk-level write for COMMIT.
Both IF clauses are available outside transactions.
For the WAL and sync guarantees, see [What success means](../../durability/write-acknowledgements.md#what-success-means).

[Chunk and area reference index](../CHUNKS.md)
