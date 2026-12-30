# SHOW SLOTS fields

`acked` is the slot's saved position, the lowest one of its partitions.
`revision` is the durable revision recorded for the table's slots. Slot delivery never passes it. It advances with each durable frontier pass (`--slot-sync-ms`). On a member of a replication group it is the last revision that the member has applied.
`lag_revisions` is how far `acked` is below `revision`, counted in revision numbers, gaps included.
`retained_bytes` is the history the slot keeps after `acked`.
`attached` is true while any watch holds the slot or one of its partitions. In a replication group only the leader has slot watches, so it is false on the other members.
`lost_reason` is `retention_limit` or `schema_filter` for a lost slot and null otherwise.

`peer` gives the sole attached watch's client as `[address]:port`, as SHOW CONNECTIONS names it. It is visible to that user, ADMIN on `*`, and MONITOR. It is null for other viewers, when the address is unknown, or when zero or several watches are attached.
`last_ack_ms` is the elapsed time in milliseconds since the most recent accepted ACK among the attached watches, or null until one of them has acknowledged.
Each partition reports the peer and ACK age of its holder. The same peer visibility rule applies. Both fields are null for an unattached partition, and the age is null until the holder accepts its first ACK.

[Feed reference index](../FEED.md)
