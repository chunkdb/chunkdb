# Edit several blocks in one chunk

One SET CHUNK statement with BLOCKS sets and deletes several blocks of a chunk in one commit.

```cql
CREATE TABLE edit_demo (kind u8) CHUNK 2 x 2
SET CHUNK 0 0 IN edit_demo BLOCKS (SET 0 0 kind = 3), (SET 1 0 kind = 5), (DELETE 0 1)
GET BLOCK 1 0 FROM edit_demo
```

Each edit uses global block coordinates and must name a distinct block in the specified chunk.

SET assigns literal or parameter values to named block columns, not expressions. Omitted values follow the [SET BLOCK rules](../blocks/block-statements.md#notes), including [commit-time stamps](../tables/commit-time.md).

DELETE clears the block and its values.
Each edit passes the same checks and the same limit on text and bytes as an individual write, in list order. In a chunk near that limit, list the edits that free space first.

Other blocks and chunk columns stay as they were. Initialize any REQUIRED chunk column without a default before the first BLOCKS write.

The statement requires WRITE and accepts 1 to 1024 edits under the request-line limit.
If a condition or validation fails, the whole edit list is refused.
Outside a transaction the reply is the chunk version. A batch that changes nothing keeps the existing version unless it publishes a message or carries an ID. The first accepted batch in a chunk gives it a version, even if it only deletes absent blocks.
In a read-write transaction the reply is NULL and the batch stages a chunk-level write for COMMIT. IF VERSION and IF ABSENT are refused there.
For the durability of a batch with and without IF, see [What success means](../../durability/write-acknowledgements.md#what-success-means).

[Chunk and area reference index](../CHUNKS.md)
