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

## In a replication group

In a [replication group](../server/replication-group.md) with synchronous writes every member keeps each slot, its positions and the history that they need. Only the leader delivers a slot. `WATCH ... SLOT`, CREATE SLOT and DROP SLOT on another member receive `INVALID_ARGUMENT reason=not_leader` with `leader_id` and `leader_endpoint`. SHOW SLOTS works on every member.

The leader puts the accepted ACKs of all slots into one log entry, at most every 100 ms. A position counts once a majority has the entry and the leader has applied it. Until then SHOW SLOTS shows the old `acked`. UNWATCH, a takeover and a member rebalance answer after that. An ACK never delays a write.

When the leadership moves, the old leader ends its slot watches with `INVALID_ARGUMENT reason=not_leader` and closes the connection. It drops ACKs that are in no entry yet. Before a [transfer or a planned stop](../server/replication-group.md#move-the-leadership) it puts the ACKs that it has into the log, so only changes with a later ACK come again. Connect to the new leader and WATCH the slot again. Members of a group join again, as after a restart.

**Repeated delivery:** a slot sends every change at least once. After a restart, a lost connection, a takeover or a new leader it continues after the last position that SHOW SLOTS reported as `acked`. Later changes come again, also when you had sent an ACK for them. That position never goes back, and no committed change is left out.

The leader measures the history of each slot once a second. When a slot passes its `slot_max_bytes`, all members lose it at the same log entry. The history of released positions can stay on disk for about 30 seconds longer, because each member removes it only after its own slot file has the position. A member that is behind keeps more. Leave room for that on every member.

CREATE SLOT, DROP SLOT and the first owner of a slot are changes of the table. They wait for statements that use it, and close it until a majority has the change.

## Large changes

Each watch queues output within its share, the table's `feed_buffer_bytes` divided among the table's watches.
A slot change larger than its share waits until the watch has sent its earlier output, then takes its turn, in arrival order, for a separate table pool of `feed_buffer_bytes`.
While it waits, the watch sends no progress events.
The server closes a connection sending any event larger than its share, including schema, progress and resync events, when no byte of it is written for `--client-io-timeout-ms`, which frees the pool; on TLS each completed record of up to 16 KiB counts as written.
It reads no ACK until less than the watch's share of that change is unsent, so set ACK TIMEOUT above the time your connection needs to receive `feed_buffer_bytes`.

[Feed reference index](../FEED.md)
