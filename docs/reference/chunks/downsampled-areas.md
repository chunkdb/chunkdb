# Downsampled areas

`SCALE k USING reduction` on GET AREA or GET BLOCKS with TO returns each populated chunk as a downsampled form: every group of k blocks on each active axis becomes one sample.
k must be positive and divide every chunk side, so a group never crosses a chunk edge; a chunk of 16 x 16 blocks with `SCALE 4` has 4 x 4 samples.
Each chunk is reduced on its own. The usual [area limits](paging-limits.md#limits) apply.
A sample is present when a block of its group is present; samples are numbered like blocks, with each side divided by k.

```cql
CREATE TABLE relief (height u16) CHUNK 4 x 4
SET BLOCKS 0 0 TO 3 3 IN relief height = pos_x + pos_y WHERE NOT EXISTS
GET AREA 0 0 TO 0 0 FROM relief SCALE 2 USING MAX
```

Each projected column, or every block column without COLUMNS, takes the value of one present block of the group:

| Reduction | Value | Column types |
| --- | --- | --- |
| MAX | The largest value. | Integers, bool, f32, f64 |
| MIN | The smallest value. | Integers, bool, f32, f64 |
| MODE | The most frequent value; of equally frequent values, the one that occurs first. | Integers, bool, bits |
| FIRST | The value of the first present block, NULL included. | All |
| ANY | The value of some present block that is not NULL; which block is unspecified. | All |

First means first in ascending local block index `x + width * (y + height * z)`, so x changes fastest.
MAX, MIN, MODE and ANY skip NULL values; their sample is NULL only when every present block of the group is NULL.
MAX and MIN skip NaN values and return NaN only when every value that is not NULL is NaN; -0 and 0 are equal, and of equal values the first wins.
A column of another type is refused with INVALID_ARGUMENT before any chunk is read.
The form keeps the chunk version, commit time, schema version and complete chunk columns, and adds section 7 with k and the reduction; see [Protocol](../../protocol/chunk-form.md#chunk-form).
SET CHUNK refuses a downsampled form.
SCALE works with COLUMNS, WITH SCHEMA, LIMIT, AFTER and transactions, and the response limit counts the downsampled forms.
LIMIT and `max_area_chunks` count chunk positions. AFTER is a chunk coordinate. BLOCKS and WHERE select blocks before reduction.

[Chunk and area reference index](../CHUNKS.md)
