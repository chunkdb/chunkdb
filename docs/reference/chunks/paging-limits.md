# Limits

GET AREA and GET BLOCKS with TO default to at most 4096 requested chunk cells and 67108864 encoded response bytes.
Configure these positive bounds with `--max-area-chunks` and `--max-area-response-bytes`; HELLO reports their effective values.
Without LIMIT or AFTER, a larger selector or response is refused.
The chunk bound applies before WHERE filters the selection. Chunk-bound errors include the configured maximum.
LIMIT or AFTER returns a map with `chunks`, `more` and `after` instead of the plain chunk array.
WITH SCHEMA wraps that map as `[schema_version, page]`.
The page visits at most LIMIT requested cells, including empty cells, and returns only populated chunks.
An omitted LIMIT uses `max_area_chunks`. The parser accepts an unsigned 64-bit integer for LIMIT and returns `SYNTAX` for a malformed value such as `-1`.
A parsed LIMIT of zero or above `max_area_chunks` returns `INVALID_ARGUMENT` with the configured maximum.
When `more` is true, resume the same selector strictly AFTER the returned coordinate; when it is false, `after` is null.
AFTER must have the table's exact coordinate arity. It may lie outside the area: the page starts at the first cell of the area after it, and is empty with `more` false if there is none.
So one coordinate can continue several areas. To read an area in parts, ask for a page of each part AFTER the same coordinate. Of the parts with `more` true take the lowest `after`, keep the chunks up to it, and use it as the next AFTER for every part. WITHIN divides a round area into such parts.
With WITHIN only the chunks inside it are requested cells.
An empty page can advance across an empty region, and the response-byte bound can end a page before its requested cell count.
If the next empty cell needs a wider cursor than the response can hold, the page ends at the last cell that fits. If even the first cursor cannot fit, the request returns `OUT_OF_RANGE`.
A populated chunk that cannot fit an otherwise empty page ends the page before it, so the next page starts at that chunk.
As a page's first cell, or in a plain area, it is refused with `OUT_OF_RANGE reason=area_entry_too_large chunk=x,y[,z] required=n limit=n`.
`required` is the encoded size of the offending row by itself with the request's reply framing. An unpaged reply has no cursor field. A page counts the coordinate cursor if more cells follow, or a null cursor if it is terminal.
That byte limit fits the row by itself. An unpaged selection with other rows can still exceed the limit. Read the chunk with GET CHUNK or fewer COLUMNS, then resume paging AFTER its coordinate.
Independent pages can observe intervening writes; pages inside a transaction share its snapshot and private writes.
CANCEL and statement timeouts can interrupt a snapshot read while it waits for a chunk lock.
A SCAN CHUNKS AFTER may lie outside its AREA; the page starts at the first chunk of the area after it.
SCAN CHUNKS runs inside a [BEGIN READ ONLY](../transactions/transaction-statements.md) transaction without SINCE: its pages list the chunks populated at the snapshot and report the snapshot's revision as `position`.
On a server started with `--read-only`, SCAN CHUNKS can read chunks outside its AREA while building or refreshing the table's coordinate index.

An empty page still provides a continuation when requested cells remain:

```cql docs-check
CREATE TABLE page_demo (kind u8) CHUNK 2 x 2
GET AREA 0 0 TO 2 0 FROM page_demo LIMIT 2 WITH SCHEMA
GET AREA 0 0 TO 2 0 FROM page_demo AFTER 1 0 LIMIT 2 WITH SCHEMA
```

```output
OK
schema_version = 1
more = true
after = [1, 0]
(empty)
schema_version = 1
more = false
after = NULL
(empty)
```

SCAN CHUNKS returns at most 1024 identities per page. Its separate 67108864-byte budget can end a page early or refuse a row that cannot fit. `--max-area-response-bytes` does not change that scan budget.
Chunk values follow [Tables](../tables/table-statements.md#limits) and [Server flags](../../SERVER_FLAGS.md).

[Chunk and area reference index](../CHUNKS.md)
