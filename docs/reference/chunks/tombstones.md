# Tombstones

GET CHUNK returns an empty form for a retained tombstone; ordinary areas and scans omit it.

SCAN CHUNKS with SINCE selects the tombstone by its stored producing revision and returns its coordinates and the version used by IF VERSION.

A scan reports current identities rather than every intervening change; use WATCH for an ordered change stream.
COMPACT TOMBSTONES requires table ADMIN and is unavailable inside transactions or on read-only servers.
BEFORE n forgets eligible retained tombstones through `min(n - 1, completed_revision)`; zero changes nothing.
Forgetting a tombstone removes its version token and permanently raises the cumulative deletion floor.

SCAN CHUNKS with SINCE below that floor returns `RESYNC_REQUIRED reason=history_lost` with `floor`, `epoch` and, when known, `current`.

Compaction does not discard a durable slot's independently retained history.
A failure during publication, including a checkpoint failure, fences the table before the server logs the cause. Use RECOVER TABLE or restart the writer to bring the table back into service.

[Chunk and area reference index](../CHUNKS.md)
