# Related data

chunkdb has no query planner and does not join tables.
Each statement addresses one table at the coordinates you name. A transaction can read several tables at one snapshot and write one table.
This page shows what to do instead, in the [CLI shell](QUICK_START.md#2-connect-the-shell).
Lookup by value needs secondary indexes, which chunkdb does not have yet; see [Known limitations](KNOWN_LIMITATIONS.md) and keep a derived table keyed by the value instead.

## Keep data read together in one table

Keep values that must change together in one table. You can put them in block columns or in chunk columns shared by the whole chunk.

```cql docs-check session=main
CREATE TABLE terrain (kind u8, height i16) CHUNK 2 x 2
SET BLOCK 0 0 IN terrain kind = 1, height = 12
GET BLOCK 0 0 FROM terrain
```

```output
OK
1
kind = 1
height = 12
```

Values that belong to the whole chunk rather than to one block go in [chunk columns](reference/CHUNKS.md), which every GET CHUNK returns with the chunk's blocks:

```cql docs-check session=main
CREATE TABLE region (kind u8) CHUNK 2 x 2 CHUNK COLUMNS (biome u8 DEFAULT 0)
SET CHUNK 0 0 IN region META biome = 3
SET BLOCK 0 0 IN region kind = 1
--blocks GET CHUNK 0 0 FROM region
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
```

## Read related chunks of two tables

Use separate tables when the data has its own writers, rights or feed consumers.
Give them the same chunk size when you want to match chunks by coordinate.
Open a read-only transaction on one connection, read the same chunk from each table, and match the results by coordinate in your client.

```cql docs-check session=main
CREATE TABLE light (level u4) CHUNK 2 x 2
SET BLOCK 0 0 IN light level = 9
BEGIN READ ONLY
--blocks GET CHUNK 0 0 FROM terrain
--blocks GET CHUNK 0 0 FROM light
COMMIT
```

```output
OK
1
OK
version = 1
schema_version = 1
commit_time_ms = <time-ms>
present = 1 of 4 blocks
block 0 0
  kind = 1
  height = 12
version = 1
schema_version = 1
commit_time_ms = <time-ms>
present = 1 of 4 blocks
block 0 0
  level = 9
(nothing written)
```

The reads use the revisions captured by the first GET, including if another connection writes to `light` before the second GET.
Use GET AREA in the same transaction to match larger regions.
To write a result based on both reads, use ordinary BEGIN and stage the result in one table. COMMIT checks both tables' read chunks before applying the write.
See [Transactions](TRANSACTIONS.md) for limits and retries.

## Keep a derived table up to date

A derived table holds values your client computes from another table, such as a summary or a lookup by value.
Here block `cx cy` of `terrain_top` holds the highest `height` in chunk `cx cy` of `terrain`, with the chunk version it was computed from.
Create the derived table and a [slot](CHANGE_FEED.md), fill it from SCAN CHUNKS and GET CHUNK, then apply each change the slot delivers:

```cql docs-check session=main
CREATE TABLE terrain_top (height i16, source_version u64) CHUNK 2 x 2
CREATE SLOT 'terrain_top' ON terrain
SET BLOCK 0 0 IN terrain_top height = 12, source_version = 1
```

```output
OK
OK
1
```

For each change, skip the chunk if its `source_version` is not lower than the change revision; otherwise read the chunk again, write its summary, and ACK the revision after the write succeeds.
The stored version lets a restarted consumer skip changes it already applied.
If the slot is lost, rebuild the derived table as in [Resume a consumer](FEED_RESUME.md).
