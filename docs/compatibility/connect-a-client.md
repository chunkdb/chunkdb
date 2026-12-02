# Connect a client

Begin with `HELLO 3`. A server rejects an unsupported protocol version before executing statements. Protocol 3 keeps existing statements, parameter and reply types, and their meanings. Clients should ignore unfamiliar map keys and check the HELLO feature list before using optional capabilities. See [Protocol](../protocol/hello-features.md) and [CQL](../CQL.md).

Check for HELLO capability `block_value_lookup` before sending GET BLOCKS FROM ... WHERE or ALLOW SCAN. The HELLO option `block_value_lookup=true` opts the connection into explicit scan admission for larger rectangular GET BLOCKS WHERE. Existing clients that use their previous HELLO and rectangular syntax keep coordinate scanning.

The Go, JavaScript and CLI packages version independently. Use a client that speaks protocol 3 and supports the statements and reply forms your application needs. A 2.0 server only understands capabilities it implements.

Use an epoch and a revision frontier for a feed or scan position. Use the chunk version returned by a read as an equality token for a conditional write. Versions can reflect a name floor after SWAP TABLES, RENAME TO or RESTORE TABLE. DESCRIBE reports the table epoch and completed frontier, which can be null in read-only mode. GET BLOCK WITH VERSION returns `[null, null]` for a chunk with no retained identity, including after tombstone compaction. Collection preserves an empty chunk's version and commit time while that identity is retained, across eviction and restart.
