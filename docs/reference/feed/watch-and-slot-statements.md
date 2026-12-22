# Table watches and slots

## Syntax

```text
CREATE SLOT [IF NOT EXISTS] 'name' ON table [IF EPOCH 'epoch'] [AREA bounds [, AREA bounds ...]] [COLUMNS a,b] [NO BEFORE] [CHUNKS] [OWNER user] [PARTITIONS n] [CHANNEL 'name' [, 'name' ...]]
DROP SLOT [IF EXISTS] 'name' ON table [IF EPOCH 'epoch']
SHOW SLOTS [ON table] [PREFIX 'name']
WATCH table [SLOT 'name'] [PARTITION p [, p ...] | MEMBER 'worker'] [AREA bounds [, AREA bounds ...]] [COLUMNS a,b] [NO BEFORE] [CHUNKS] [AFTER epoch revision] [ACK TIMEOUT ms] [TAKEOVER] [CHANNEL 'name' [, 'name' ...]]
WATCH CATALOG [AFTER epoch revision]
WATCH AREA bounds [, AREA bounds ...]
ACK revision [GENERATION 'token']
UNWATCH
APPLY $1
APPLY GROUP $1 [$2 ...]
APPLY CATALOG $1
SHOW APPLIED CATALOG
WATCH table REPLICATION [AFTER epoch revision]

bounds := cx0 cy0 [cz0] TO cx1 cy1 [cz1]
```

## Arguments

- `name`: quoted `[a-z_][a-z0-9_]*`, 1 through 63 bytes.
- `AREA`: inclusive chunk-coordinate rectangle or cuboid with exactly the table's active axes; transactions are clipped to it.
- `AREA ..., AREA ...`: WATCH and CREATE SLOT take up to 64 areas with the same axes and keep a chunk inside any of them; WATCH SLOT accepts areas only when they are the slot's areas, in any order and with repeats.
- `WATCH AREA`: replaces the areas of a streaming ordinary table watch without SLOT and takes the same areas as WATCH.
- `COLUMNS`: project block values in declared order; column IDs preserve the projection across renames, and chunk metadata remains complete.
- `NO BEFORE`: omit previous block and chunk-metadata rows from mutation events.
- `CHUNKS`: receive each relevant committed chunk's version and whole form instead of block changes; while an ordinary watch or a watch of an unpartitioned slot lags, repeated changes of a chunk merge (see [Notes](#notes)).
- `OWNER`: the user the slot belongs to; it defaults to the user running CREATE SLOT, and the user need not exist yet.
- `PARTITIONS`: split the slot into 1 through 256 partitions by chunk, fixed at creation; see [Partitions](partitions.md#partitions). Without it a slot has one partition.
- `PARTITION`: with SLOT, the partitions, numbered from 0, that a manual watch holds. A manual watch without PARTITION holds every partition of the slot.
- `PREFIX`: list only slots whose names start with this quoted text, which follows the slot-name rule.
- `epoch` is a 32-hex-digit table or catalog identity. Dropping and recreating a table changes its identity.
- `revision` is an unsigned 64-bit position. Revisions increase with committed changes and can have gaps.
- `AFTER`: resume after this position; it does not acknowledge anything.
- `TAKEOVER`: replace the slot's watcher after publishing its accepted ACK and closing its connection.
  The owner replacing its own watch needs READ; replacing another user additionally needs ADMIN on `*`.
- `ACK TIMEOUT` takes positive milliseconds and requires SLOT. The connection closes when its oldest fully sent, unacknowledged mutation expires.
- `SLOT`: retain history for this named consumer across restarts; only one watcher can hold each partition at a time. After RESTORE TABLE, an offline restore or SWAP TABLES, its next watch without AFTER starts with resync until you acknowledge a later revision.
  If an area restore discarded chunk state or `SKIP DAMAGED` omitted chunks from the restored table, a watch with or without SLOT receives `resync` for an AFTER position from the backed-up epoch, even at the backup cut.
  Its owner needs READ; another user also needs ADMIN on `*`, with or without AFTER or TAKEOVER, for as long as the watch lasts.
- `CHANNEL` accepts up to 64 quoted channel names of 1 to 63 bytes matching `[a-z_][a-z0-9_.]*`. A change qualifies when its commit publishes on any of these channels.
- `MEMBER` joins a partitioned slot's group under a quoted worker name. It requires ACK TIMEOUT and disallows PARTITION, AFTER and TAKEOVER. See [Member groups](member-groups.md#member-groups).
- `IF EPOCH`: require the named table to match the quoted 32-digit hexadecimal epoch from DESCRIBE or WATCH. Use it in standalone CREATE SLOT and DROP SLOT, including conditional no-ops.

## Returns

- CREATE and DROP SLOT: `OK`, including authorized conditional no-ops.
- SHOW SLOTS returns visible slot maps with `table`, `name`, `epoch`, `acked`, `revision`, `lag_revisions`, `retained_bytes`, `attached`, `peer`, `last_ack_ms`, `lost`, `lost_reason`, `filters`, `owner`, and `partitions`, in that order. MONITOR can list slots on every table.
  `filters.areas` lists the areas in coordinate order, or is null for the whole table. `filters.area` gives the only area, or is null with none or several. See [Protocol](../../protocol/watch-and-durable-slots.md#slot-filter-map) for the complete filters map.
  The owner and users with MANAGES USERS can see `owner`. Other users receive null. An authorized conditional CREATE SLOT with OWNER still checks for a matching owner.
  `partitions` lists one `{partition, acked, attached, peer, last_ack_ms}` map per partition, including partition 0 for a slot created without PARTITIONS.
- WATCH: start position, followed by change or chunks, schema, progress, or resync events.
- WATCH CATALOG: the catalog epoch and the revision it starts at, followed by catalog, progress and resync events; see [WATCH CATALOG](watch-catalog.md#watch-catalog).
- [APPLY and APPLY GROUP](apply.md) return `applied` or `skipped` for one source commit or event.
- [APPLY CATALOG](apply.md#apply-catalog) returns the saved upstream catalog position. SHOW APPLIED CATALOG returns that position or null.
- WATCH AREA: `{epoch, revision}`, after the pushes sent with the old areas, including buffered CHUNKS pushes.
  Later pushes carry changes after that revision in the new areas.
  If the watch needs to resync while draining the old areas, the reply precedes the resync.
  Read a newly watched area after this reply, and apply a pushed change only above the version you read.
- ACK: no success reply; it is accepted only inside a slot watch.
- UNWATCH: `OK` after the last push; ordinary statements can then resume.
- WATCH SLOT MEMBER also returns `generation` and the assigned `partitions`, and may end with a rebalance event.

## Notes

CREATE SLOT accepts an AREA list, COLUMNS, NO BEFORE, CHUNKS, OWNER, PARTITIONS, and CHANNEL once each, in any order after the table name and optional IF EPOCH clause.
WATCH table accepts its options once each in any order. COLUMNS on both statements accepts parentheses around its names. SHOW SLOTS accepts ON and PREFIX in either order.
Under `--auth none`, CREATE SLOT without OWNER records no owner.
A slot without a recorded owner takes the user of its first authenticated attachment, saved before the watch starts. Concurrent attachments use the saved owner when checking access.

Slot catch-up requires canonical archived WAL names. The first and last revisions in an archived WAL filename are decimal with no leading zeroes. A malformed archived WAL name is a storage error.

Conditional slot creation preserves an existing position, owner and lost state when its filters and partition count match, and its OWNER when given.
WATCH inherits omitted slot filters and rejects supplied filters that differ.
For CHANNEL it compares distinct names, ignoring order and repeats. SHOW SLOTS and catalog slot records report `filters.channels` in lexical order, with null for a slot without CHANNEL.
A matching commit carries its message and the same data it would carry without CHANNEL. AREA clips that data and drops the change and its message if no data remains inside the areas. COLUMNS, NO BEFORE and CHUNKS keep their usual effects.
Without AREA a watch can receive a matching message from an unchanged write. Skipped commits can advance progress, and WATCH AREA changes only the areas.
A dropped projected column makes the slot lost with `reason=schema_filter`.
SHOW SLOTS preserves its IDs and uses null for names that no longer exist.
SHOW SLOTS `revision` is the durable revision recorded for the table's slots, which slot delivery never passes; it advances with each durable frontier pass (`--slot-sync-ms`).
`lag_revisions` is how far `acked` is below `revision`, counted in revision numbers, gaps included.
`retained_bytes` is the history the slot keeps after `acked`: how many bytes its consumer is behind.
`attached` is true while any watch holds the slot or one of its partitions. A manual watch asking for a held partition receives SLOT_BUSY unless it can use TAKEOVER on another manual watch.

See [Slot attachment reporting](slot-reporting.md) for `peer` and `last_ack_ms`.

Expiry deletions ([Expiry](../tables/expiry.md#expiry)) are change events of user `@expire`, one per chunk. The deleted blocks have null after rows. Their before rows follow the watch's NO BEFORE option.
No user name starts with `@`, so `@expire` never names a client.

Conditional removal still checks rights and requires an existing table.
Change events contain complete before and after metadata rows when chunk columns change.
A null metadata before row means the chunk had never been written.
Metadata-only changes remain visible under block-column projections.
In both `change` and `chunks` pushes, `tag` is the commit's [write tag](../../protocol/write-tags.md#write-tags), a bulk value of 0 to 256 bytes, or null when absent.
Live watches and durable slot replay deliver the same tag, including slot catch-up after a restart. Each fragment kept by AREA or a partitioned watch carries the transaction's tag.
Watches have no idle timeout.
A full WATCH on a connection that already watches receives PROTOCOL and closes. Use WATCH AREA to change the areas of an ordinary watch without SLOT.
Watches without SLOT that have the same AREA and CHANNEL sets, COLUMNS, NO BEFORE and CHUNKS can reuse a projected event and its encoding while the group's cache retains it. The groups share `feed_buffer_bytes` per table equally in addition to the live feed history. If a projection exceeds its group's share or has been evicted, another member may project and encode it again while the underlying event remains in the live history.
After ordinary UNWATCH, the subscription is removed and its configured history linger begins before success returns.

On a `relaxed` table, a watch without SLOT can report a committed change before its WAL batch reaches disk. A crash can lose changes that the watch already delivered. Ordinary progress can include those revisions. After recovery, a saved position that might include lost changes receives `resync`, even in the same epoch. See the [durability contract](../../DURABILITY_CONTRACT.md).

Slot delivery stops at the durable frontier, including in relaxed mode.
By default, the table worker waits 5 ms between frontier passes for native `fsync-wal` writer tables and 100 ms for other tables. Storage work and scheduling can extend the time to delivery. Set `--slot-sync-ms` to override the interval for every table.
Slot watches catching up through the same archived range can share WAL replay. Slow watches can fall behind the shared window and continue from their own positions with the usual retention rules.
Several ordered slot pushes can arrive together on the stream. Each `change` retains its own revision and becomes ACK-eligible when its complete push is sent.
ACK persistence is asynchronous; UNWATCH persists that watch's eligible ACK before returning.
A periodic ACK that fails before the slot record is replaced starts a one-second retry window. During the window, retention defers marking affected slots lost. The table fences writes if the ACKs remain unresolved at the end of the window or immediately if the replacement's durability is uncertain. See [Periodic ACKs](../../durability/slot-handoffs.md#periodic-acks).
On plain TCP, a client can send its last ACK and UNWATCH, half-close its write side, and read through OK.
When a manual slot watch ends after losing access or exceeding an ACK or output deadline, its claim is released before the terminal reply or socket closure, so reconnecting can claim it immediately. For member lifecycle rules, see [Member groups](member-groups.md#member-groups).
After a crash, changes can repeat.
Store the applied position atomically with your own output to prevent duplicate effects.

## Limits

Defaults are 64 watches, 67108864 live feed bytes per table, and 1073741824 retained bytes per slot.
Decoded replay windows on a table share the greater of `feed_buffer_bytes` and 256 KiB of credit. One additional revision within that limit can wait while ready watches drain the window. A watch can hold its current pending change while waiting for output credit.
Slot watches on a table share another `feed_buffer_bytes` of credit for replay state carried between durable frontiers. Finished replay passes release their pin on archived files.
Each watch queues output within its share, the table's `feed_buffer_bytes` divided among the table's watches.
An ordinary watch that exhausts its share or falls behind retained history receives `resync`. Keep reading while [rebuilding state](../../FEED_RESUME.md#rebuild-after-resync).
A slot change larger than its share waits until the watch has sent its earlier output, then takes its turn, in arrival order, for a separate table pool of `feed_buffer_bytes`.
While it waits, the watch sends no progress events.
The server closes a connection sending any event larger than its share, including schema, progress and resync events, when no byte of it is written for `--client-io-timeout-ms`, which frees the pool; on TLS each completed record of up to 16 KiB counts as written.
It reads no ACK until less than the watch's share of that change is unsent, so set ACK TIMEOUT above the time your connection needs to receive `feed_buffer_bytes`.
Ordinary history lingers for 30000 ms after the last watch; slots keep history active independently.
See [Change feed](../../CHANGE_FEED.md) and [Resume a consumer](../../FEED_RESUME.md) for overflow and recovery.

CREATE SLOT requires `feed_slots`, persisted filters require `slot_filters`, and two or more partitions require `slot_partitions`.
[Enable missing features](../tables/feature-activation.md#feature-activation) before creating a slot. These commands never enable features implicitly.

[Feed reference index](../FEED.md)
