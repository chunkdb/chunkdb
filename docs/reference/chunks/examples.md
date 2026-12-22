# Examples

Run the examples in order on a fresh server to reproduce the versions for `chunk_demo` and `volume_demo`. Before the file transfer, set `EXAMPLE_DIR` to a writable directory.

```cql docs-check session=main
CREATE TABLE chunk_demo (kind u8) CHUNK 2 x 2
SET BLOCK 0 0 IN chunk_demo kind = 1
--blocks GET CHUNK 0 0 FROM chunk_demo
--blocks GET AREA 0 0 TO 0 0 FROM chunk_demo
GET AREA AROUND 0 0 RADIUS 0 FROM chunk_demo
SCAN CHUNKS FROM chunk_demo LIMIT 1
```

```output
OK
1
version = 1
schema_version = 1
commit_time_ms = <time-ms>
present = 1 of 4 blocks
block 0 0
  kind = 1
chunk 0 0
  version = 1
  schema_version = 1
  commit_time_ms = <time-ms>
  present = 1 of 4 blocks
  block 0 0
    kind = 1
chunk 0 0
  version = 1
  schema_version = 1
  commit_time_ms = <time-ms>
  present = 1 of 4 blocks
chunks:
  1) [0, 0, 1]
more = false
epoch = <epoch>
position = 1
retained_deletion_floor = 0
```

To replace a chunk through the CLI, save its complete binary form, then supply it as input:

```sh docs-check-shell
chunk-cli --uri "$CHUNKDB_URI" --out "$EXAMPLE_DIR/chunk.bin" "GET CHUNK 0 0 FROM chunk_demo"
chunk-cli --uri "$CHUNKDB_URI" --in "$EXAMPLE_DIR/chunk.bin" 'SET CHUNK 1 0 IN chunk_demo $1'
```

```output
wrote 105 bytes to <example-dir>/chunk.bin
2
```

Client APIs can construct a chunk form directly.

A three-dimensional table uses three coordinates for both blocks and chunks:

```cql docs-check session=main
CREATE TABLE volume_demo (kind u8) CHUNK 2 x 2 x 2 CHUNK COLUMNS (owner u8 DEFAULT 0)
SET CHUNK 0 0 0 IN volume_demo META owner = 7
SET BLOCK 1 1 1 IN volume_demo kind = 3
GET BLOCK 1 1 1 FROM volume_demo
```

```output
OK
1
2
kind = 3
```

The metadata write populates the chunk before any block exists.

## Filter a scan

WHERE keeps the present blocks for which the condition is true; a block where it is false or NULL is left out.
Without SINCE, a scan with WHERE or BLOCKS lists only chunks with a matching block, and WITH DATA returns a form of those blocks with complete chunk columns.
LIMIT counts every chunk the page visits, kept or not, so a page can hold fewer rows than LIMIT, or none.
A BLOCKS scan uses the index to read chunk data only for chunks that intersect its block box.
With BLOCKS, LIMIT also counts excluded candidates within the selection's chunk x range.
The `after` cursor can therefore lie outside the BLOCKS selection, including on an empty page.
Continue AFTER the returned `after` coordinate while `more` is true; it is null when `more` is false.

```cql docs-check session=main
SET BLOCK 3 1 IN chunk_demo kind = 4
SCAN CHUNKS FROM chunk_demo WHERE kind > 2 LIMIT 1
SCAN CHUNKS FROM chunk_demo AFTER 0 0 WHERE kind > 2
```

```output
3
chunks = []
more = true
after = [0, 0]
epoch = <epoch>
position = 3
retained_deletion_floor = 0
chunks:
  1) [1, 0, 3]
more = false
after = NULL
epoch = <epoch>
position = 3
retained_deletion_floor = 0
```

A scan with SINCE requires WITH DATA when it uses WHERE or BLOCKS.
A scan with AREA or AREA AROUND can use SINCE without WITH DATA when it omits WHERE.
With SINCE, a scan lists every identity in its selected region that changed after the revision, or every changed identity when the scan covers the whole table.
When WITH DATA is present, each row includes a form of the matching blocks or null when no block matches or the chunk was deleted.
A consumer that replaces each listed chunk with that form, or drops the chunk on null, holds exactly the matching blocks.

To follow a filtered scan, start WATCH AFTER the first page's `epoch` and `position` as in [Resume a consumer](../../FEED_RESUME.md), keep the scan's area when specified, and apply the same condition to each change's blocks.
For a BLOCKS scan, apply the same block bounds to each change.
This converges when the condition reads only the block's own columns, EXISTS and positions.
A change to a chunk column carries no blocks, so a condition on `chunk.column` needs the chunk read again with GET CHUNK when that column changes; a condition with NOW() selects at the time of each statement.

[Chunk and area reference index](../CHUNKS.md)
