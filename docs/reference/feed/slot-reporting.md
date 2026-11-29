# Slot attachment reporting

`peer` gives the sole attached watch's client as `[address]:port`, as SHOW CONNECTIONS names it. It is visible to that user, ADMIN on `*`, and MONITOR. It is null for other viewers, when the address is unknown, or when zero or several watches are attached.
`last_ack_ms` is the elapsed time in milliseconds since the most recent accepted ACK among the attached watches, or null until one of them has acknowledged.
Each partition reports the peer and ACK age of its holder. The same peer visibility rule applies. Both fields are null for an unattached partition, and the age is null until the holder accepts its first ACK.

[Feed reference index](../FEED.md)
