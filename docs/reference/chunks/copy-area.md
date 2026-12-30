# Copy and move areas

COPY AREA places the blocks of one area at another position, in the same table or in another one. MOVE AREA does the same inside one table and removes the blocks from their old place. Each statement is one commit. You need READ on the source table and WRITE on the target table.

## Syntax

```text
COPY selection FROM source INTO target AT x y [z] [CLEAR ABSENT] [WHERE condition] [RETURNING [OLD | NEW] (* | column, ...)] [TAG $n]
MOVE selection IN table AT x y [z] [CLEAR ABSENT] [WHERE condition] [RETURNING [OLD | NEW] (* | column, ...)] [TAG $n]

selection:
    AREA cx0 cy0 [cz0] TO cx1 cy1 [cz1]
    AREA AROUND cx cy [cz] RADIUS radius [WITHIN cx0 cy0 [cz0] TO cx1 cy1 [cz1]]
    BLOCKS x0 y0 [z0] TO x1 y1 [z1]
```

```cql
CREATE TABLE plans (kind u8, label text(16) NULL) CHUNK 8 x 8
CREATE TABLE world (kind u8, label text(16) NULL, owner u32 DEFAULT 0) CHUNK 16 x 16
SET BLOCKS 0 0 TO 9 4 IN plans kind=1 WHERE NOT EXISTS
COPY BLOCKS 0 0 TO 9 4 FROM plans INTO world AT -5 30
COPY BLOCKS 0 0 TO 9 4 FROM plans INTO world AT -5 40 CLEAR ABSENT WHERE kind > 0
MOVE BLOCKS -5 30 TO 4 34 IN world AT -3 31
```

## Positions

The selection works as in [area writes](area-writes.md): AREA and AREA AROUND take chunk coordinates of the source table, and BLOCKS takes inclusive block coordinates.

AT always takes block coordinates. It names the block of the target that receives the lowest corner of the selection's box. For AREA that corner is the lowest block of the first chunk. For AREA AROUND it is the lowest block of the chunk at the center minus the radius on every axis. The offset does not have to match chunk borders, and the two tables can have different chunk sizes. Both tables need the number of dimensions that the statement uses.

WITHIN selects fewer chunks and does not move that corner, so the parts of a divided COPY use the same AT as the whole one. The parts are separate commits, and a later part reads what an earlier one wrote. Together they equal the whole only if the source and target areas do not overlap.

A selected or target block outside the 64-bit coordinates gives OUT_OF_RANGE. So does AREA AROUND if its center plus or minus the radius is outside them on any axis, or if the lowest block of the chunk at the center minus the radius is. Both hold also with WITHIN, even if it leaves no chunk.

## Which blocks change

- Every value comes from the source as it was before the statement, also if the two areas overlap in any direction.
- A selected block replaces the block at its target position, or creates one. No option skips occupied positions.
- An absent block of the selection leaves its target position alone. With CLEAR ABSENT it deletes the block there, so the target box becomes an exact copy.
- WHERE selects from the present blocks of the source, as in GET. It reads block columns, `chunk.` columns and positions of the source. A block that it refuses is not copied, and CLEAR ABSENT does not clear its target. `NOW()` is the time when the statement starts.
- MOVE removes the selected blocks first and then places them. A block that WHERE refuses stays.

## Columns

Columns pair by name. Each column of the source must exist in the target with the same type, or the statement returns `INVALID_ARGUMENT reason=incompatible_columns`. Otherwise COPY writes each block as [SET BLOCK](../blocks/block-statements.md) with the columns of the source does.

- A target column that the source lacks takes its DEFAULT, NULL, or zero or empty value in a new block. An existing block keeps its value. Such a column cannot be REQUIRED.
- NULL in a target column that cannot be NULL returns INVALID_ARGUMENT.
- A target column with [DEFAULT COMMIT_TIME](../tables/commit-time.md) is never copied. The commit stamps every block that it changes.
- An [expiry column](../tables/expiry.md) is copied like any other column, so a copy expires at the same time as its original.
- Every changed block passes the [checks](../tables/checks.md) of the target table, at its new position.
- Chunk columns are neither copied nor moved. A new target chunk takes the defaults of its table. If the target table has a REQUIRED chunk column without a default, set it with `SET CHUNK ... META` first.

## Results

The [reply](../../protocol/area-writes.md) is the one of an area write. It counts changed chunks and blocks of the target table and lists the new version of each changed chunk. A block that already has the copied values does not count and keeps its version. MOVE counts emptied positions too.

RETURNING returns rows of the target table at their target positions. NEW is the default and omits blocks that the statement deleted. OLD omits blocks that it created.

A feed of the target table gets one change with all blocks. COPY gives the feed of another source table nothing. MOVE is one change with deleted, changed and new blocks, and it does not say which block came from where.

Like area writes, these statements take no PUBLISH and no ID. To repeat one safely, run it after `BEGIN ID $n`. See [Request IDs](../../protocol/request-ids.md).

## Transactions and concurrent writes

Outside a transaction the statement locks the chunks that it reads and writes, waits for running writes on them, and never conflicts with a write. If one of two tables is dropped, renamed or replaced meanwhile, it returns `CONFLICT reason=table_changed`. If it waits for one of them longer than `--txn-max-duration-ms`, it returns `CONFLICT reason=duration`. Nothing changes in either case. The commit is synced before success. Earlier relaxed writes of the source can still be lost, as for the [inputs of a transaction](../../durability/transaction-inputs.md).

Between BEGIN and COMMIT the statement reads the transaction's view and changes its private copies. COMMIT depends on every chunk that it read or could write. RETURNING NEW of a DEFAULT COMMIT_TIME column is refused there.

## Limits

The server checks these limits before it changes anything.

- The selection has at most `limits.max_area_chunks` chunks and `limits.txn_max_read_chunks` chunks of the source table.
- The target blocks lie in at most `limits.txn_max_written_chunks` chunks of the target table, 1024 by default. For MOVE the chunks of the selection count too.
- The [transaction memory limits](../../SERVER_FLAGS.md#transactions-and-change-feed) cover the private copies of the written chunks, and inside a transaction also those of the chunks that it reads.
- The reply and RETURNING have the [limits of area writes](area-writes.md#results-and-limits).

[Chunk and area reference index](../CHUNKS.md)
