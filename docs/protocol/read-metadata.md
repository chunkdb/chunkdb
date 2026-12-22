# Read metadata

DESCRIBE returns `table`, `version`, `columns`, `chunk`, `large`, `options`, `epoch`, `revision`, `dims`, and `chunk_columns`, followed by any of `checks`, `indexes`, and `fenced` in that order. Column maps contain `id`, `name`, `type`, `null`, `required`, and `default`, in that order.

`version` is the schema version; `revision` is the completed commit frontier within the 32-hex-digit table epoch.
Inside a transaction, DESCRIBE's snapshot `revision` is informational. COMMIT validates chunk observations from data statements.
Read-only mode encodes an unknown frontier as null; read-write mode returns an unsigned integer.
When the server has a fenced table's metadata, DESCRIBE adds `fenced` with the reason and encodes the frontier as null. If that metadata is unavailable, DESCRIBE returns INTERNAL with the fence reason.
If tombstone compaction fences a table during publication, the reason is `tombstone compaction failed during publication`. The server makes the fence visible before logging the failure, including a checkpoint failure during compaction.
The frontier includes terminal reservation gaps but never crosses an unfinished producer.

| GET clauses | Encoded value |
| --- | --- |
| BLOCK without metadata | Row array, or null. |
| BLOCK WITH VERSION | `[chunk_version, row_or_null]`. |
| BLOCK WITH SCHEMA | `[schema_version, row_or_null]`. |
| BLOCK with both | `[chunk_version, schema_version, row_or_null]`, regardless of clause order. |
| AREA or BLOCKS with TO | An array of `[coordinates..., form]` rows. LIMIT or AFTER returns a map with `chunks`, `more`, `after`, in that order. |
| AREA or BLOCKS with TO and WITH SCHEMA | `[schema_version, result]`, with the same array or page map. |

GET BLOCK has a fixed 67,108,864-byte encoded reply limit. HELLO's `max_response_bytes` applies to GET AREA and all GET BLOCKS forms. See [point-list reads](block-batches.md) and [lookups by value](secondary-indexes.md#block-lookups-by-value) for the other GET BLOCKS replies.

Versions and rows share the chunk read or transaction snapshot boundary; schemas remain pinned by the table lease.
Transaction-private modified chunks have null versions until committed.
A block's absent row can have a version when its containing chunk retains a committed version.
Collection retains empty chunks' producing versions and times in checked tombstones.
Never-written chunks and identities forgotten by tombstone compaction have null versions.
For a written chunk in an ordinary table, GET BLOCK WITH VERSION, point-list GET BLOCKS WITH VERSION, GET CHUNK, GET AREA, rectangular GET BLOCKS and SCAN CHUNKS return its producing revision or the table's name floor, whichever is higher.
These statements return the primary's producing revision on a follower.
Schema versions remain known for absent rows and empty areas; area consistency otherwise remains unchanged.
Coordinate tuples contain exactly `dims` signed values: x and y, then z only in a three-dimensional table.
