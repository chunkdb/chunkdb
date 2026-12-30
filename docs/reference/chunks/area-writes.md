# Area writes and SET CHUNKS

Use one statement to update or delete blocks across chunks, or to replace several whole chunks in a table. You need WRITE on the table. A failed condition, invalid form, expression error, failed check or oversized reply leaves every target unchanged.

## Select blocks

```text
SET selection IN table column = expression [, ...] [WHERE condition] [RETURNING [OLD | NEW] (* | column, ...)] [TAG $n]
DELETE selection FROM table [WHERE condition] [RETURNING [OLD] (* | column, ...)] [TAG $n]

selection:
    AREA cx0 cy0 [cz0] TO cx1 cy1 [cz1]
    AREA AROUND cx cy [cz] RADIUS radius [WITHIN cx0 cy0 [cz0] TO cx1 cy1 [cz1]]
    BLOCKS x0 y0 [z0] TO x1 y1 [z1]
```

AREA selects whole chunks by inclusive corners. AREA AROUND selects chunks within the Euclidean radius, including its boundary, and WITHIN keeps only those inside a box of chunks. BLOCKS clips to inclusive block coordinates even when a corner falls inside a chunk. Supply z on a 3D table. [GET](chunk-statements.md) accepts the same selections.

```cql
CREATE TABLE terrain (height u16, wet bool DEFAULT false) CHUNK 4 x 4
SET BLOCKS -1 0 TO 1 0 IN terrain height=10 WHERE NOT EXISTS
SET AREA AROUND 0 0 RADIUS 1 IN terrain height=height+2 WHERE height=10 RETURNING NEW height
DELETE BLOCKS 0 0 TO 1 0 FROM terrain WHERE height=12 RETURNING OLD *
GET AREA -1 0 TO 0 0 FROM terrain WHERE height=12
```

Without WHERE, SET updates present blocks. With WHERE, SET evaluates the [condition](../../cql/conditions.md) at every selected position. A true result at an absent position creates a block. There, EXISTS is false and block columns read as NULL. Use `WHERE EXISTS AND ...` to restrict an update to existing blocks. New blocks follow the [SET BLOCK defaults and REQUIRED rules](../blocks/block-statements.md#notes). DELETE visits only present blocks. Both skip false and unknown results.

Assignments and WHERE read the values before the statement. NOW() has the same value for the entire commit. RETURNING uses NEW by default for SET and OLD for DELETE. OLD omits newly created blocks. A DELETE accepts only OLD.

## Replace whole chunks

```text
SET CHUNKS IN table (cx cy [cz] $n [IF VERSION version | IF ABSENT]) [, ...] [TAG $n]
```

For example, `SET CHUNKS IN terrain (0 0 $1 IF VERSION 17), (-1 0 $2 IF ABSENT)` takes two [full chunk forms](../../protocol/chunk-form.md), each with the current schema. Each destination appears once. The form replaces block data and chunk metadata. The server assigns the new version and commit time.

IF VERSION compares the destination's current reported version with an unsigned integer literal. A never-written chunk compares as zero. IF ABSENT accepts an unpopulated chunk, including a retained empty chunk. Non-default chunk metadata can make a chunk populated even with no blocks. If a condition fails, VERSION_MISMATCH names the chunk and its current version. Read the destination again before deciding whether to retry the batch.

## In a transaction

Between BEGIN and COMMIT these statements change the transaction's private view, as [SET BLOCK and SET CHUNK](../transactions/transaction-statements.md) do. A refused statement stages nothing. The reply has null `versions`, because COMMIT assigns the revision. The transaction reads every chunk an area write selects, including those it leaves unchanged, so a later change to one of them can make COMMIT conflict. IF VERSION, IF ABSENT, NOW() and RETURNING NEW of a DEFAULT COMMIT_TIME column are refused.

These statements take no PUBLISH and no ID of their own. The server retains only the revision of a commit, not this reply. To send one again safely, run it after `BEGIN ID $n` and COMMIT. See [Request IDs](../../protocol/request-ids.md).

## Results and limits

The [reply](../../protocol/area-writes.md) counts changed chunks and blocks and lists the new version of each changed chunk. Replacing only metadata can change a chunk with zero block changes. Equal values retain their versions. A statement that changes nothing returns zero counts and an empty version list.

All changed chunks share a revision and commit time. A watch receives the matching changes together. The server [syncs the whole commit](../../durability/write-acknowledgements.md) before success even on a relaxed table. This can take longer than an ordinary relaxed write.

HELLO reports the effective limits. Area selectors must fit `limits.max_area_chunks`, 4096 by default. With WITHIN only the chunks inside it count. Each write locks all targeted chunks, including those later skipped by WHERE. The number of targets must fit `limits.txn_max_written_chunks`, 1024 by default. The [transaction memory limits](../../SERVER_FLAGS.md#transactions-and-change-feed) cover the fixed payload and presence bitmap of each target before filtering, plus variable data, pending text and bytes changes, and metadata for private copies. `var_max_chunk_bytes` applies to each chunk as the statement leaves it, whatever order its blocks change in.

The complete reply must fit `limits.max_area_response_bytes`, and RETURNING can emit at most `limits.max_returning_rows` rows, which is 65536. Writes have no LIMIT or AFTER.

To place existing blocks somewhere else, use [COPY and MOVE](copy-area.md).

[Chunk and area reference index](../CHUNKS.md)
