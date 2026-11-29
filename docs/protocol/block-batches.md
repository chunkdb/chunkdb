# Block batches

The point-list form `GET BLOCKS (x y [z]), ... FROM table` returns an array of GET BLOCK rows or nulls, in request order, with coordinates implicit by position.
WITH VERSION wraps each entry as `[chunk_version, row_or_null]`.
WITH SCHEMA wraps the entire reply as `[schema_version, entries]` once, regardless of clause order.
The reply contains at most 1024 entries and must fit `max_response_bytes` including all RESP3 framing. If it exceeds the byte bound, the server replies with `OUT_OF_RANGE reason=response_limit`.
The server reserves output credit as the encoded reply grows.
For rectangular GET BLOCKS with TO, the reply contains chunk forms as in GET AREA.
For table-wide GET BLOCKS with WHERE, see [block lookups by value](secondary-indexes.md#block-lookups-by-value).

`SET CHUNK ... BLOCKS` accepts up to 1024 edits and uses regular typed parameters for SET assignments.
It returns the destination chunk's version as SET CHUNK does, or null for a successful write staged in a transaction.
An IF clause that refuses the write returns `VERSION_MISMATCH current=<version>`, with current zero for a never-written chunk.
Inside a transaction, cancellation or a statement timeout before the decision leaves the read set, staged writes, and staged message as they were.

The `block_batches` feature permits [GET BLOCKS with a point list](#block-batches) and [SET CHUNK BLOCKS](../reference/chunks/block-edits.md#edit-several-blocks-in-one-chunk).
