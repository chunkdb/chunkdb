# Replication watch

WATCH REPLICATION delivers commits through the live completed frontier with the producing operation's durability. Collection and compaction pushes follow durable publication of their coordinate-index decisions and have separate live resume positions. If a published maintenance decision cannot produce a replication entry, replication history requires resync while the durable decision and ordinary feed and slot frontier keep their guarantees. Replication history is in memory and is lost on primary restart. A position outside retained capture requires a new baseline. Backup and WAL archive restore create a new epoch and cannot seed a follower in the original epoch. See [Replication watch](../reference/feed/watch-replication.md#watch-replication).

APPLY makes a received single-table commit durable before it acknowledges success.
