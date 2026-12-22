# Data model

A table is a sparse grid with a schema. The schema gives each column a name, a type, and rules for omitted values. A new table has no blocks. You create a table before writing to it. See [CREATE TABLE](reference/tables/table-statements.md).

## Blocks and chunks

A block is one cell at signed coordinates `x y` in 2D or `x y z` in 3D. SET BLOCK makes a block present. On an existing block, omitted values stay unchanged except for [commit-time stamps](reference/tables/commit-time.md). DELETE BLOCK makes the cell absent. A present block can have a NULL column or hold zero values. GET BLOCK returns the row for a present block and NULL for an absent block. See [Blocks](reference/blocks/block-statements.md).

A chunk is a rectangle or cuboid of blocks with a fixed shape. `CHUNK 2 x 2` creates four block positions per chunk. `CHUNK 2 x 2 x 2` creates eight and selects 3D. The default is 2D with 16 × 16 blocks per chunk. `LARGE` controls how chunks are grouped on disk. The default is 8 × 8 chunks in 2D and 8 × 8 × 1 in 3D. Set `LARGE 8 x 8 x 8` at creation to group eight chunks along each 3D axis. Both shapes are fixed at creation. See [Table geometry](reference/tables/table-statements.md#arguments).

Chunk coordinates use the same number of axes as block coordinates. Divide each block coordinate by the corresponding chunk side and round down. In a table with chunk width 2, block x-coordinates `-2` and `-1` are in chunk x-coordinate `-1`, and `0` and `1` are in chunk x-coordinate `0`. GET CHUNK and GET AREA take chunk coordinates. GET BLOCK, point lists and BLOCKS selections use block coordinates. [GET BLOCKS FROM ... WHERE](reference/blocks/block-value-lookups.md) searches the table without input coordinates. See [Chunks and areas](reference/chunks/chunk-statements.md).

Each write that changes a chunk gives it a new version, which IF VERSION compares before a later write. See [Versions and positions](cql/versions-and-positions.md).

## Block columns and chunk columns

Block columns store one row per present block. Chunk columns store one metadata row for the whole chunk and have their own names. SET CHUNK with META updates only the named metadata values. Conditions can read them as `chunk.column`. See [CQL conditions](cql/conditions.md#conditions).

SET BLOCK must supply each REQUIRED block column when creating a block, even if the column has a DEFAULT. Other omitted block columns take their DEFAULT, then NULL if allowed, then zero or the type's empty value. REQUIRED and NULL are mutually exclusive.

When SET CHUNK with META initializes a chunk, omitted columns take their DEFAULT, including REQUIRED columns with a DEFAULT. Other omitted columns use NULL if allowed, then zero or the type's empty value. A REQUIRED chunk column without a default must be initialized with META or a complete chunk form before the first SET BLOCK.

A chunk is populated if it has a present block or if any chunk column differs from its default row. Set metadata on an empty 3D chunk, list it, and write a block. The aggregate checks the defaulted chunk column. The final write omits the REQUIRED block column at an absent position and is refused. The output shows versions from a fresh data directory. Run this in the [chunk-cli shell](QUICK_START.md#2-connect-the-shell).

```cql docs-check
CREATE TABLE voxel_guide (kind u8 REQUIRED DEFAULT 1, label text(16) NULL) CHUNK 2 x 2 x 2 CHUNK COLUMNS (owner u16 DEFAULT 0, zone u8 REQUIRED DEFAULT 2)
SET CHUNK -1 0 0 IN voxel_guide META owner = 7
SCAN CHUNKS FROM voxel_guide
SET BLOCK -1 1 1 IN voxel_guide kind = 3
GET BLOCK -1 1 1 FROM voxel_guide
AGGREGATE CHUNK -1 0 0 FROM voxel_guide COUNT(*) WHERE chunk.zone = 2
SET BLOCK -2 0 0 IN voxel_guide label = 'stone'
```

```output
OK
1
chunks:
  1) [-1, 0, 0, 1]
more = false
epoch = <epoch>
position = 1
retained_deletion_floor = 0
2
kind = 3
label = NULL
count(*) = 1
error: INVALID_ARGUMENT reason=invalid_argument column kind is REQUIRED: a new block must give it
```

## Column types

| Type | Values |
| --- | --- |
| `uN`, `iN` | Unsigned integers from 1 to 64 bits and signed integers from 2 to 64 bits |
| `bool` | TRUE or FALSE |
| `f32`, `f64` | Floating-point values, including infinities and NaN |
| `bits(N)` | A fixed sequence of 1 to 65,535 bits |
| `text(max)`, `bytes(max)` | UTF-8 text or opaque bytes, bounded by a byte count |

Both column domains use these types. Every table needs at least one fixed-width block column. Each chunk has a shared variable-value byte budget for text and bytes in both domains. See [Type and schema limits](reference/tables/table-statements.md#limits).

## Change a schema

ALTER TABLE adds, drops, and renames block and chunk columns. For block columns it can also change a type within its family, change the DEFAULT, NULL, or REQUIRED attributes, or add and drop checks on block values. A non-nullable `u64` block column can use DEFAULT COMMIT_TIME. A schema change advances the table's schema version. See [ALTER TABLE](reference/tables/table-statements.md) and [Commit time](reference/tables/commit-time.md#commit-time).

Adding a column supplies its initial value to existing rows. Changing a block column's default affects future blocks. Narrowing a type without a conversion requires every stored value to fit. DROP NULL requires the column to have no stored NULLs. Use [MIGRATE](reference/migrations/migrate.md) to record named schema changes that can be safely rerun.

```cql docs-check
ALTER TABLE voxel_guide ADD COLUMN light u4 DEFAULT 15
GET BLOCK -1 1 1 FROM voxel_guide
```

```output
OK
kind = 3
label = NULL
light = 15
```
