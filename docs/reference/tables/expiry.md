# Expiry

With `expire_column = c`, the server deletes each block on a primary table whose column `c` holds a time t with 0 < t <= now, in Unix milliseconds.
A follower receives these deletes through [APPLY](../feed/apply.md#apply).
NULL and 0 never expire; for a time to live, write `expires = NOW() + ttl_ms`.
An expired block stays visible until the sweep deletes it. This table-wide lookup uses ALLOW SCAN because its OR condition needs a scan. The example leaves expiry disabled so the query can test a stored expired value.

```cql docs-check
CREATE TABLE expiry_demo (kind u8, expires u64 NULL) CHUNK 2 x 2
SET BLOCK 0 0 IN expiry_demo kind = 1, expires = NULL
SET BLOCK 1 0 IN expiry_demo kind = 2, expires = 0
SET BLOCK 0 1 IN expiry_demo kind = 3, expires = 1
SET BLOCK 1 1 IN expiry_demo kind = 4, expires = 18446744073709551615
--json GET BLOCKS FROM expiry_demo WHERE expires IS NULL OR expires = 0 OR expires > NOW() COLUMNS kind ALLOW SCAN
```

```output
OK
1
2
3
4
{"rows":[[0,0,1],[1,0,2],[1,1,4]],"more":false,"after":null}
```

The shared maintenance workers sweep each such table, one sweep at a time, the next starting about a second after the previous one ended.
In a group with [synchronous writes](../server/replication-group.md#take-writes-with-a-quorum) only the leader sweeps, on one separate worker, and the other members report no lag.
A sweep reads every populated chunk in coordinate order, at most 64 chunks per worker turn, and other tables' work runs between its turns.
Each chunk with expired blocks is one ordinary commit, decided under its chunk lock, so a write that moves the time ahead first keeps its block.
Its change event has user `@expire`, and the WAL, slots and backups see it as any other delete.
A sweep never waits for a schema change, drop or reopen of its table; it skips the table instead, and those wait at most for the running turn.
When an indexed writer holds index admission, the sweep leaves the chunk for a later sweep so the worker can continue.
Expiry deletions follow the table's [durability mode](../../durability/write-acknowledgements.md).
In `relaxed` mode a crash can lose a deletion whose WAL entry was still batched or unsynced.
After a restart the next sweep starts from the first chunk.
SHOW METRICS reports `chunkdb_expiry_lag_seconds`, `chunkdb_expired_blocks_total` and `chunkdb_expiry_failed_passes_total` per primary table with an `expire_column`; see [Server statements](../server/metrics.md#notes).

[Table reference index](../TABLES.md)
