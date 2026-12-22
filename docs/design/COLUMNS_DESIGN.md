# Typed columns and schema history
The [CQL reference](../CQL.md) defines supported types and conversions; the [storage reference](../STORAGE_FORMAT.md) specifies their encoding.

## State layout

Each column has a permanent id, name, type, null/required flags and optional default.
Fixed-width values are column-major packed arrays with optional validity bitmaps; presence is a separate bitmap.
Text and bytes values use ordered VARS entries keyed by column id and block index.
Absent blocks, NULL values and padding use canonical zero bits.
Tables retain at least one fixed-width column and bound total fixed payload and variable bytes.

## Positions instead of keys

A block has no key, pointer or map entry of its own: its place is computed from its coordinates, `x + width * (y + height * z)` over the local coordinates of its chunk.
A present block costs its column bits, one presence bit and one validity bit per nullable column; there is no per-block entry with a key.
Reading or writing a block is arithmetic and a bit access, in constant time, without hashing, probing or allocation.
Neighbouring blocks are adjacent in each column's array, so area reads and scans walk contiguous memory, and reading one column touches only that column's bytes.
The cost is that a loaded chunk holds full arrays even when few of its blocks are present; a chunk with no present block is collected.
Maps exist only at chunk level: the chunks of a large chunk, the large chunks of a table and the registry of loaded instances, each keyed by chunk coordinates.
A point read or write of a loaded chunk does two lookups by coordinate: its large chunk, then the chunk. The third map is used only when a chunk is loaded or freed.
A write that flushes its chunk's WAL batch also finds the chunk's stream among the open WAL streams, by the address of the chunk object. In relaxed mode it adds the WAL file to the set of unsynced files.
Opening a WAL stream, a checkpoint, an open transaction and a change feed's archive do further lookups.
[Chunk registries](CHUNK_KEY_CACHE.md) describes the two maps, what a lookup costs and how `chunkdb_chunk_map_bench` measures it.

## Schema evolution

The CKMF version 5 table manifest stores current columns and the history needed to rebuild previous schemas.
Images and WAL frames identify their schema version; loading translates values by stable column ids and recorded conversions.
New columns receive their default, null, or zero/empty value as their flags require during translation; dropped columns disappear and renames preserve identity.
ADD of a required column needs a default for existing blocks.
Widening and explicit conversion policies publish one new schema version atomically.
Narrowing without conversion first publishes a temporary constraint, validates stored values and then commits or removes the constraint.
Writer restart removes an interrupted narrowing constraint without committing its proposed type change.
A restore of a backup that caught the constraint removes it from the restored table the same way.
ALTER COLUMN SET or DROP DEFAULT, SET NULL and SET or DROP REQUIRED publish one attribute change, which records the column before it; existing values stay, and a column added earlier still takes the DEFAULT of its own version.
DROP NULL is a narrowing of nullability: its temporary constraint refuses NULL writes to the column while stored values are checked, and the first NULL found refuses the change with its block.
ADD CHECK works the same way: its temporary constraint is the check, evaluated for every write while every stored block is evaluated, and the first block that fails refuses it; CHECK constraints are stored per schema version and planned once per version, so a table without them evaluates nothing on writes.
SET REQUIRED needs no check: existing blocks of a column that is not NULL always hold a value, and REQUIRED applies to new blocks.

## Wire form

Chunk transfers carry revision, schema version, presence, fixed payload and variable entries.
SET CHUNK refuses a mismatched schema before changing data.
Typed SET BLOCK fills unspecified columns according to defaults/nullability and validates all supplied values before mutation.
Whole-chunk writes include their text/bytes values; they do not depend on an additional metadata API.
