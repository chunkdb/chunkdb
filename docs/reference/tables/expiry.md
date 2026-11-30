# Expiry

With `expire_column = c`, the server deletes each block on a primary table whose column `c` holds a time t with 0 < t <= now, in Unix milliseconds.
A follower receives these deletes through [APPLY](../feed/apply.md#apply).
NULL and 0 never expire; for a time to live, write `expires = NOW() + ttl_ms`.
An expired block stays visible until the sweep deletes it. To read all unexpired blocks when the expiry column is named `expires`, use `WHERE expires IS NULL OR expires = 0 OR expires > NOW()`.
The shared maintenance workers sweep each such table, one sweep at a time, the next starting about a second after the previous one ended.
A sweep reads every populated chunk in coordinate order, at most 64 chunks per worker turn, and other tables' work runs between its turns.
Each chunk with expired blocks is one ordinary commit, decided under its chunk lock, so a write that moves the time ahead first keeps its block.
Its change event has user `@expire`, and the WAL, slots and backups see it as any other delete.
A sweep never waits for a schema change, drop or reopen of its table; it skips the table instead, and those wait at most for the running turn.
Expiry deletions follow the table's [durability mode](../../durability/write-acknowledgements.md).
In `relaxed` mode a crash can lose a deletion whose WAL entry was still batched or unsynced.
After a restart the next sweep starts from the first chunk.
SHOW METRICS reports `chunkdb_expiry_lag_seconds`, `chunkdb_expired_blocks_total` and `chunkdb_expiry_failed_passes_total` per primary table with an `expire_column`; see [Server statements](../server/metrics.md#notes).

[Table reference index](../TABLES.md)
