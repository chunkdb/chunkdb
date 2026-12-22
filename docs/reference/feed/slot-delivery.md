# Slot delivery and ACKs

Slot delivery stops at the durable frontier, including in relaxed mode.
By default, the table worker waits 5 ms between frontier passes for native `fsync-wal` writer tables and 100 ms for other tables. Storage work and scheduling can extend the time to delivery. Set `--slot-sync-ms` to override the interval for every table.
Slot watches catching up through the same archived range can share WAL replay. Slow watches can fall behind the shared window and continue from their own positions with the usual retention rules.

An ACK may advance through the accepted WATCH start and fully sent change, chunks or progress pushes. Schema and resync pushes do not raise that bound. A member ACK requires its WATCH generation.

ACK persistence is asynchronous. UNWATCH persists the watch's accepted ACK before returning OK.
A periodic ACK that fails before the slot record is replaced starts a one-second retry window. During the window, retention defers marking affected slots lost. The table fences writes if the ACKs remain unresolved at the end of the window or immediately if the replacement's durability is uncertain. See [Periodic ACKs](../../durability/slot-handoffs.md#periodic-acks).
On plain TCP, a client can send its last ACK and UNWATCH, half-close its write side, and read through OK.
When a manual slot watch ends after losing access or exceeding an ACK or output deadline, its claim is released before the terminal reply or socket closure, so reconnecting can claim it immediately. For member lifecycle rules, see [Member groups](member-groups.md#member-groups).
After a crash, changes can repeat.
Store the applied position atomically with your own output to prevent duplicate effects.

## Large changes

Each watch queues output within its share, the table's `feed_buffer_bytes` divided among the table's watches.
A slot change larger than its share waits until the watch has sent its earlier output, then takes its turn, in arrival order, for a separate table pool of `feed_buffer_bytes`.
While it waits, the watch sends no progress events.
The server closes a connection sending any event larger than its share, including schema, progress and resync events, when no byte of it is written for `--client-io-timeout-ms`, which frees the pool; on TLS each completed record of up to 16 KiB counts as written.
It reads no ACK until less than the watch's share of that change is unsent, so set ACK TIMEOUT above the time your connection needs to receive `feed_buffer_bytes`.

[Feed reference index](../FEED.md)
