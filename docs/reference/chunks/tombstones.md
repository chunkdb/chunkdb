# Tombstones

A chunk that a write leaves empty keeps its version as a tombstone. GET CHUNK returns an empty form for it. Ordinary areas and scans omit it.

SCAN CHUNKS with SINCE selects the tombstone by its stored producing revision and returns its coordinates and the version used by IF VERSION.
A scan reports current identities rather than every intervening change. Use [WATCH](../FEED.md) for an ordered change stream.

## Forget tombstones

`COMPACT TOMBSTONES table BEFORE n` requires ADMIN on the table. It is unavailable inside transactions, on followers and on read-only servers.
It forgets retained tombstones through revision `min(n - 1, completed_revision)` and returns the retained-deletion floor. `BEFORE 0` and `BEFORE 1` change nothing.
Forgetting a tombstone removes its version token and permanently raises the deletion floor.
In a [replication group](../server/replication-group.md#take-writes-with-a-quorum) run it on the leader, which compacts the table on every member. There an empty chunk becomes a tombstone when the leader collects it, usually within a minute.

SCAN CHUNKS with SINCE below that floor returns `RESYNC_REQUIRED reason=history_lost` with `floor`, `epoch` and, when known, `current`.

Compaction does not discard a durable slot's independently retained history.
A failure during publication fences the table. Use [RECOVER TABLE](../tables/recovery.md) or restart the writer to bring the table back into service. In a replication group RECOVER TABLE is refused. A leader that cannot finish a compaction that the group has decided returns `OUTCOME_UNKNOWN stage=replication_quorum reason=storage` and stops leading. Restart that member, which finishes the compaction, and use the new leader.

[Chunk and area reference index](../CHUNKS.md)
