# Connect a client

Begin with `HELLO 3`. A server rejects an unsupported protocol version before executing statements. See [Transport and greeting](../protocol/transport-and-greeting.md), [HELLO capabilities](../protocol/hello-features.md) and [CQL](../CQL.md).

Check for HELLO capability `block_value_lookup` before sending GET BLOCKS FROM ... WHERE or ALLOW SCAN, and `explain` before sending [EXPLAIN](../reference/blocks/explain.md). Rectangular GET BLOCKS WHERE uses coordinate scanning when the session leaves `block_value_lookup` off and the request omits ALLOW SCAN. For rectangles covering more than 16 chunks, either setting `block_value_lookup=true` or sending ALLOW SCAN lets the server select a qualifying index. ALLOW SCAN permits coordinate fallback when a usable index plan is unavailable or reaches a page bound. See [Rectangular block selections](../reference/chunks/chunk-statements.md#arguments).

The Go, JavaScript and CLI packages version independently. Use a client that speaks protocol 3 and supports the statements and reply forms your application needs. A 2.0 server only understands capabilities it implements.

Use an epoch and a revision frontier for a feed or scan position. Use the chunk version returned by a read as an equality token for a conditional write. Versions can reflect a name floor after SWAP TABLES, RENAME TO or RESTORE TABLE. DESCRIBE reports the table epoch and completed frontier, which can be null in read-only mode. GET BLOCK WITH VERSION returns `[null, null]` for a chunk with no retained identity, including after tombstone compaction. Collection preserves an empty chunk's version and commit time while that identity is retained, across eviction and restart.
