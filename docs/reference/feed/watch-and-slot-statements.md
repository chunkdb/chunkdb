# Table watches and slots

## Syntax

```text
CREATE SLOT [IF NOT EXISTS] 'name' ON table [IF EPOCH 'epoch'] [AT DEFINITION 'key'] [AREA bounds [, AREA bounds ...]] [COLUMNS a,b] [NO BEFORE] [CHUNKS] [OWNER user] [PARTITIONS n] [CHANNEL 'name' [, 'name' ...]]
DROP SLOT [IF EXISTS] 'name' ON table [IF EPOCH 'epoch'] [AT DEFINITION 'key']
SHOW SLOTS [ON table] [PREFIX 'name']
WATCH table [RANGE n] [SLOT 'name'] [PARTITION p [, p ...] | MEMBER 'worker'] [AREA bounds [, AREA bounds ...]] [COLUMNS a,b] [NO BEFORE] [CHUNKS] [AFTER epoch revision] [ACK TIMEOUT ms] [TAKEOVER] [CHANNEL 'name' [, 'name' ...]]
WATCH CATALOG [AFTER epoch revision]
WATCH AREA bounds [, AREA bounds ...]
ACK revision [GENERATION 'token']
UNWATCH
WATCH table REPLICATION [AFTER epoch revision]
APPLY $1
APPLY GROUP $1 [$2 ...]
APPLY CATALOG $1
SHOW APPLIED CATALOG

bounds := cx0 cy0 [cz0] TO cx1 cy1 [cz1]
```

## Arguments

- Slot and member names use quoted `[a-z_][a-z0-9_]*`, 1 through 63 bytes. CREATE SLOT refuses names that begin with `chunkdb_`, which the server keeps for its own slots. A slot that has such a name already stays usable.
- `AREA`: inclusive chunk-coordinate rectangle or cuboid with exactly the table's active axes; transactions are clipped to it.
- `AREA ..., AREA ...`: WATCH and CREATE SLOT take up to 64 areas with the same axes and keep a chunk inside any of them; WATCH SLOT accepts areas only when they are the slot's areas, in any order and with repeats.
- `WATCH AREA`: replaces the areas of a streaming ordinary table watch without SLOT and takes the same areas as WATCH.
- `COLUMNS`: send only these block columns, in the order you list them; column IDs preserve the projection across renames, and chunk metadata remains complete.
- `NO BEFORE`: omit previous block and chunk-metadata rows from mutation events.
- `CHUNKS`: receive each relevant committed chunk's version and whole form instead of block changes; while an ordinary watch or a watch of an unpartitioned slot lags, repeated changes of a chunk merge (see [Notes](#notes)).
- `OWNER`: the user the slot belongs to; it defaults to the user running CREATE SLOT, and the user need not exist yet.
- `PARTITIONS`: split the slot into 1 through 256 partitions by chunk, fixed at creation; see [Partitions](partitions.md#partitions). Without it a slot has one partition.
- `PARTITION`: with SLOT, the partitions, numbered from 0, that a manual watch holds. A manual watch without PARTITION holds every partition of the slot.
- `PREFIX`: list only slots whose names start with this quoted text, which follows the slot-name rule.
- `epoch` is a 32-hex-digit table or catalog identity. Dropping and recreating a table changes its identity.
- `revision` is an unsigned 64-bit position. Revisions increase with committed changes and can have gaps.
- `AFTER` takes an unquoted epoch and a revision. It resumes after that position without acknowledging it. A manual slot watch cannot rewind below its saved ACKs.
- `TAKEOVER`: replace the slot's watcher after publishing its accepted ACK and closing its connection.
  The owner replacing its own watch needs READ; replacing another user additionally needs ADMIN on `*`.
- `ACK TIMEOUT` takes positive milliseconds and requires SLOT. The connection closes when its oldest fully sent, unacknowledged mutation expires.
- `SLOT`: retain history for this named consumer across restarts; only one watcher can hold each partition at a time. After RESTORE TABLE, an offline restore or SWAP TABLES, its next watch without AFTER starts with resync until you acknowledge a later revision.
  If an area restore discarded chunk state or `SKIP DAMAGED` omitted chunks from the restored table, a watch with or without SLOT receives `resync` for an AFTER position from the backed-up epoch, even at the backup cut.
  Its owner needs READ; another user also needs ADMIN on `*`, with or without AFTER or TAKEOVER, for as long as the watch lasts.
- `CHANNEL` accepts up to 64 quoted channel names of 1 to 63 bytes matching `[a-z_][a-z0-9_.]*`. A change qualifies when its commit publishes on any of these channels.
- `MEMBER` joins a partitioned slot's group under a quoted worker name. It requires ACK TIMEOUT of at most 2147483647 ms and disallows PARTITION, AFTER and TAKEOVER. See [Member groups](member-groups.md#member-groups).
- `IF EPOCH`: require the named table to match the quoted 32-digit hexadecimal epoch from DESCRIBE or WATCH. Use it in standalone CREATE SLOT and DROP SLOT, including conditional no-ops.

## Returns

- CREATE and DROP SLOT: `OK`, including authorized conditional no-ops.
- SHOW SLOTS returns visible slot maps with `table`, `name`, `epoch`, `acked`, `revision`, `lag_revisions`, `retained_bytes`, `attached`, `peer`, `last_ack_ms`, `lost`, `lost_reason`, `filters`, `owner`, and `partitions`, in that order. Without ON it covers the tables you can access. SHOW SLOTS ON needs READ on the table. MONITOR can list slots on every table.
  `filters.areas` lists the areas in coordinate order, or is null for the whole table. `filters.area` gives the only area, or is null with none or several. See [Protocol](../../protocol/watch-and-durable-slots.md#slot-filter-map) for the complete filters map and [SHOW SLOTS fields](slot-reporting.md) for the positions and attachment fields.
  The owner and users with MANAGES USERS can see `owner`. Other users receive null. An authorized conditional CREATE SLOT with OWNER still checks for a matching owner.
  `partitions` lists one `{partition, acked, attached, peer, last_ack_ms}` map per partition, including partition 0 for a slot created without PARTITIONS.
- WATCH returns `{epoch, revision}` followed by pushes. A [replication watch](watch-replication.md) uses its own commit and maintenance pushes.
- WATCH CATALOG: the catalog epoch and the revision it starts at, followed by catalog, progress and resync events; see [WATCH CATALOG](watch-catalog.md#watch-catalog).
- [APPLY and APPLY GROUP](apply.md) return `applied` or `skipped` for one source commit or event.
- [APPLY CATALOG](apply.md#apply-catalog) returns the saved `{epoch, revision}` of the upstream catalog. SHOW APPLIED CATALOG returns that position or null.
- WATCH AREA: `{epoch, revision}`, after the pushes sent with the old areas, including buffered CHUNKS pushes.
  Later pushes carry changes after that revision in the new areas.
  If the watch needs to resync while draining the old areas, the reply precedes the resync.
  Read a newly watched area after this reply, and apply a pushed change only above the version you read.
- ACK: no success reply; it is accepted only inside a slot watch.
- UNWATCH: `OK` after the last push; ordinary statements can then resume.
- `WATCH table SLOT 'name' MEMBER 'worker' ACK TIMEOUT ms` also returns `generation` and the assigned `partitions`, and may end with a rebalance event.

## Notes

CREATE SLOT accepts an AREA list, COLUMNS, NO BEFORE, CHUNKS, OWNER, PARTITIONS, and CHANNEL once each, in any order after the table name and optional IF EPOCH clause. AT DEFINITION is for [sharded tables](../tables/range-statements.md#several-groups).
WATCH table accepts its options once each in any order. COLUMNS on both statements accepts parentheses around its names. SHOW SLOTS accepts ON and PREFIX in either order.
Under `--auth none`, CREATE SLOT without OWNER records no owner.
A slot without a recorded owner takes the user of its first authenticated attachment, saved before the watch starts. Concurrent attachments use the saved owner when checking access.

Conditional slot creation preserves an existing position, owner and lost state when its filters and partition count match, and its OWNER when given.
WATCH inherits omitted slot filters and rejects supplied filters that differ. COLUMNS must list the same columns in the same order.
For CHANNEL it compares distinct names, ignoring order and repeats. SHOW SLOTS and catalog slot records report `filters.channels` in lexical order, with null for a slot without CHANNEL.
A matching commit carries its message and the same data it would carry without CHANNEL. AREA clips that data and drops the change and its message if no data remains inside the areas. COLUMNS, NO BEFORE and CHUNKS keep their usual effects.
Without AREA a watch can receive a matching message from an unchanged write. Skipped commits can advance progress, and WATCH AREA changes only the areas.

After a projected column is dropped, SHOW SLOTS reports `lost_reason=schema_filter`, keeps the column ID and sets its name to null. A new attachment returns `SLOT_LOST reason=schema_filter`.

A manual watch asking for a held partition receives SLOT_BUSY unless it can use TAKEOVER on another manual watch.

Expiry deletions ([Expiry](../tables/expiry.md#expiry)) are change events of user `@expire`, one per chunk. The deleted blocks have null after rows. Their before rows follow the watch's NO BEFORE option.
No user name starts with `@`, so `@expire` never names a client.

Conditional removal still checks rights and requires an existing table.
Change events contain complete before and after metadata rows when chunk columns change.

A metadata before row is null for a previously unwritten chunk or when NO BEFORE is active.

Metadata-only changes remain visible under block-column projections.
In both `change` and `chunks` pushes, `tag` is the commit's [write tag](../../protocol/write-tags.md#write-tags), a bulk value of 0 to 256 bytes, or null when absent.
Live watches and durable slot replay deliver the same tag, including slot catch-up after a restart. Each fragment kept by AREA or a partitioned watch carries the transaction's tag.
Watches have no idle timeout.
While a watch is open the connection takes only UNWATCH, WATCH AREA and, on a slot watch, ACK. Anything else, including a second WATCH or an ACK without SLOT, receives `PROTOCOL reason=watch_protocol` and closes.
ACK, UNWATCH and WATCH AREA count toward the user's [`statements_per_sec`](../users/user-statements.md) limit. A refused one receives RATE_LIMITED between pushes, has no effect and leaves the watch open.
WATCH, ACK, UNWATCH, CREATE SLOT, DROP SLOT and SHOW SLOTS do not run inside a transaction.
After ordinary UNWATCH, the subscription is removed and its configured history linger begins before success returns.

In a replication group the leader takes CREATE SLOT, DROP SLOT and WATCH with SLOT, and every member has the slots. See [In a replication group](slot-delivery.md#in-a-replication-group).

See [Slot delivery and ACKs](slot-delivery.md) for the durable frontier, `--slot-sync-ms`, the ACK bound and ACK persistence.

## Limits

Defaults are 64 watches, 67108864 live feed bytes per table, and 1073741824 retained bytes per slot.
Each watch queues output within its share, the table's `feed_buffer_bytes` divided among the table's watches. An ordinary watch that exhausts its share or falls behind the live history receives `resync`. See [Large slot changes](slot-delivery.md#large-changes) for a slot change above the share.
Ordinary history lingers for 30000 ms after the last watch; slots keep history active independently.
See [Change feed](../../CHANGE_FEED.md) and [Resume a consumer](../../FEED_RESUME.md) for overflow and recovery.

CREATE SLOT requires `feed_slots`, persisted filters require `slot_filters`, and two or more partitions require `slot_partitions`.
[Enable missing features](../tables/feature-activation.md#feature-activation) before creating a slot. These commands never enable features implicitly.

[Feed reference index](../FEED.md)
