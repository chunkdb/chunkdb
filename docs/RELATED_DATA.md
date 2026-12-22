# Related data

chunkdb does not join tables.

Each data query addresses one table. A transaction can read several tables at one snapshot and write one table. Run these examples in order in the [CLI shell](QUICK_START.md#2-connect-the-shell) with a fresh data directory.

For lookups within one table, index a block column and use `GET BLOCKS FROM table WHERE condition`. Text and bytes indexes use a declared PREFIX length.

## Keep data read together in one table

Put values that must change together in one table. One SET BLOCK changes `kind` and `height` together. Put values shared by the whole chunk, such as `biome`, in [chunk columns](reference/chunks/chunk-statements.md#arguments). GET CHUNK returns both kinds of columns from one chunk state.

```cql docs-check session=main
CREATE TABLE terrain (kind u8, height i16) CHUNK 2 x 2 CHUNK COLUMNS (biome u8 DEFAULT 0)
SET CHUNK 0 0 IN terrain META biome = 3
SET BLOCK 0 0 IN terrain kind = 1, height = 12
--blocks GET CHUNK 0 0 FROM terrain
```

```output
OK
1
2
version = 2
schema_version = 1
commit_time_ms = <time-ms>
present = 1 of 4 blocks
chunk_columns:
  biome = 3
block 0 0
  kind = 1
  height = 12
```

## Read related chunks of two tables

Use separate tables for data with separate writers or permissions. Give the tables the same dimensions and chunk size so matching coordinates cover the same space.
Open a read-only transaction on one connection and match the returned chunks by coordinate in your application.

```cql docs-check session=main
CREATE TABLE entities (units u16) CHUNK 2 x 2
SET BLOCK 0 0 IN entities units = 9
BEGIN READ ONLY
--blocks GET CHUNK 0 0 FROM terrain
--blocks GET CHUNK 0 0 FROM entities
COMMIT
```

```output
OK
1
OK
version = 2
schema_version = 1
commit_time_ms = <time-ms>
present = 1 of 4 blocks
chunk_columns:
  biome = 3
block 0 0
  kind = 1
  height = 12
version = 1
schema_version = 1
commit_time_ms = <time-ms>
present = 1 of 4 blocks
block 0 0
  units = 9
(nothing written)
```

The first executable statement after BEGIN, including DESCRIBE, captures one cut. Both reads use that cut even if either table changes between them.
Each table has its own revision. If two independent writes happen on either side of the cut, the reads can see the earlier write alone.
For larger regions, use [GET AREA or GET BLOCKS](reference/chunks/chunk-statements.md) on each table in the same transaction. Match rows by coordinate, since either table can omit empty chunks. AGGREGATE and read-only SCAN CHUNKS pages also use the cut.
READ ONLY skips the transaction's chunk-count limit. Per-statement limits and the transaction's duration and history budgets still apply. [Transaction limits](TRANSACTIONS.md#limits)
Use the pair after COMMIT succeeds. On `CONFLICT reason=snapshot_busy`, `history_limit`, `duration` or `table_changed`, discard the reads and start a new transaction. See [transaction limits and errors](reference/transactions/errors.md#errors).
To write a result based on these GET CHUNK reads, use ordinary BEGIN. COMMIT checks both chunks' revisions before publishing writes to one table. CQL cannot atomically write both tables in one transaction.

## Keep a derived table up to date

A derived table holds values your application computes, such as a summary or a lookup keyed by a value you map to coordinates.
Here block `cx cy` of `terrain_top` holds the highest `height` in terrain chunk `cx cy` and its source version. Start a [change feed slot](CHANGE_FEED.md) and seed the summary:

```cql docs-check session=main
CREATE TABLE terrain_top (height i16 NULL, source_version u64) CHUNK 2 x 2 WITH durability_mode = 'fsync-wal'
CREATE SLOT 'terrain_top' ON terrain
AGGREGATE CHUNK 0 0 FROM terrain MAX(height)
SET BLOCK 0 0 IN terrain_top height = 12, source_version = 2
GET BLOCK 0 0 FROM terrain_top
```

```output
OK
OK
max(height) = 12
1
height = 12
source_version = 2
```

In a running application, use SCAN CHUNKS WITH DATA to seed the table. For later slot changes, skip revisions already applied to that chunk. Otherwise compute the summary from GET CHUNK, using a null height for an emptied chunk.
Write each chunk's height and source version in one SET BLOCK. Durably apply the summary for every chunk affected by a slot revision before acknowledging that revision. One source transaction can change several chunks at the same revision. `fsync-wal` makes each summary durable before SET BLOCK succeeds. With a relaxed destination, wait for a successful [FLUSH WAL](durability/flush-wal.md) after all the summaries for that revision are written, then ACK.
Readers see the last applied summary, which can lag behind `terrain`. The stored version lets a restarted consumer skip changes it already applied. If the slot is lost, follow [Resume a consumer](FEED_RESUME.md).


## Look up blocks by value

Use a secondary index when the lookup starts with a block value. In this example, `kind` finds the terrain blocks, and each row gives you their coordinates and `height`.

```cql
ENABLE FEATURE 'secondary_indexes'
CREATE INDEX terrain_by_kind ON terrain (kind)
GET BLOCKS FROM terrain WHERE kind = 1 COLUMNS height
```

For the terrain written above, the page contains one row `[0, 0, 12]`, `more` is false and `after` is null. Enabling the directory feature requires ADMIN on `*`. Creating the index requires ADMIN on `terrain`. Readers use the same query with READ on `terrain`. Add AND terms for conditions on other columns. Use the returned block coordinates with GET BLOCK or group them into a point-list GET BLOCKS on a related table. [Lookup options and paging](reference/blocks/block-value-lookups.md)
