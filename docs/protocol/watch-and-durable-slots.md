# Change feed protocol

## WATCH and durable slots

WATCH replies with a map containing `epoch` and `revision` for its starting position.
The 32-hex-digit epoch identifies the table for a table watch and the catalog for WATCH CATALOG.
The following list notation describes push elements, rather than literal wire bytes:

- `[change, epoch, revision, commit_time_ms, user, schema_version, blocks, tag, txn, chunk_changes]`, with each block `[x, y, before, after]` or `[x, y, z, before, after]`.
- `[change, ..., chunk_changes, messages]` when the commit published a message: `messages` is an array of `[channel, message]` bulk pairs.
- `[change, ..., chunk_changes, messages, txn_tables]` when a cross-table transaction made the commit: `messages` is then always present and can be empty, and `txn_tables` is an array of `[table, epoch]` bulk pairs.
- `[schema, {epoch, revision, schema_version, dims, columns, chunk_columns}]`, using DESCRIBE column maps.
- `[resync, epoch, revision, parent_epoch, fork_revision]`, requesting consumer state reconstruction.
- `[progress, epoch, revision]`, marking a sender-drained cut during idle or filtered periods.

The `tag` in a change or chunks push is bulk bytes (possibly empty) for a tagged commit, or null for an untagged commit.
`txn` is the positive integer `txn` of COMMIT's reply for a cross-table transaction, one that wrote several tables, and null for any other commit. A commit of one table with a [request ID](request-ids.md) also has null: only its reply and SHOW COMMIT name its transaction. The `feed_transactions` capability in HELLO announces it. Clients that read elements by position and ignore trailing ones keep working.
`txn_tables` names every table the transaction changed, by its name at the commit and its epoch, in name order. The pushes of one transaction carry the same `txn` and `txn_tables`, each on its own table's watch with that table's revision. A consumer holds the complete transaction once it has the push of each listed epoch. A table whose writes changed nothing is not listed. When a transaction with a request ID changed nothing at all, one written table takes a revision for it and is listed, but slots and filtered watches only progress past that empty change.
A filtered watch can drop a listed table's push. Its progress past the transaction's revision in COMMIT's `versions` shows that nothing more follows. A slot delivers the same `txn` and `txn_tables` after a restart.
Transaction IDs belong to the data directory that ran the COMMIT. On a follower, pushes keep the source's ID.
A schema map gives the table's `dims`, the watched block columns, and all chunk columns of its `schema_version`.
The trailing `messages` and `txn_tables` elements are specific to change and chunks pushes. Replication commits carry ten elements.
Resync lineage fields are null when no parent lineage is recorded.
If an area restore discarded chunk state or `SKIP DAMAGED` omitted chunks from the restored table, WATCH AFTER from the backed-up epoch receives `resync` even at the backup cut. The push still includes the recorded parent epoch and fork revision.

Block rows follow the requested COLUMNS order, or schema order when there is no projection. Chunk metadata rows follow their schema order. Change rows use the [reply types](reply-encoding.md). Null denotes absent rows or NULL values and an anonymous user.
In ordinary changes, coordinates beyond int64 absolute range are represented as `[chunk_coordinate, local_block_offset]` on that axis.
One transaction, [area write or SET CHUNKS batch](area-writes.md) forms one change. AREA keeps chunks inside any listed area, and a partitioned watch keeps chunks of the partitions it holds above their saved positions.
AREA drops a change that keeps no matching data, along with its message. Without AREA, COLUMNS, NO BEFORE and CHUNKS preserve messages even when there are no blocks.
Each partition watch that keeps data from a commit also receives its message. Without AREA, the watch that owns the chunk of the publishing WAL frame can receive the message even when it keeps no data.
`CHANNEL 'name' [, 'name' ...]` selects mutations that carry a message on any listed channel. It accepts up to 64 names with the same quoted syntax as PUBLISH.
A matching commit carries its message and the same data the watch would otherwise deliver with its other filters. AREA still drops a change with no data in its areas.
Schema, progress, resync and terminal output follow the usual rules. WATCH AREA keeps the channel filter.
Revisions have gaps and define order; timestamps do not.
AFTER can resume at a progress revision within the retained prefix, including a gap without a change frame.

An ordinary table watch can receive multiple complete pushes in one read or a single push across reads. If it falls behind live history or exhausts its output share, the server signals the gap with `resync`. On output overflow, the server can discard unsent pushes. It finishes a started push and preserves pending control replies before sending `resync`. Later changes follow the resync position on the same stream. [Rebuild after resync](../FEED_RESUME.md#rebuild-after-resync) before treating the consumer as current.

On a `relaxed` table, ordinary WATCH can send a committed change while its WAL frame is still buffered in memory. The sender preserves revision order, so an earlier write with an unresolved outcome can delay later changes. An ordinary `change`, `chunks`, or `progress` push conveys a live position with no crash-survival guarantee for relaxed writes. A watch attached to a slot sends changes and progress only through the persisted durable frontier.
After an unclean shutdown, a `relaxed` table sends `resync` for ordinary and replication AFTER positions that could include lost changes, including the last revision below the previous writer's reserved ceiling. The server can report that same revision as the current live position. Changing the durability mode does not clear those positions. `WATCH REPLICATION AFTER` at revision 0 still works on a table that recovered empty. A restored fork can continue when its prefix is provable.

Only UNWATCH, WATCH AREA, and ACK on a slot watch are accepted while streaming; another statement receives PROTOCOL and closes.
WATCH AREA replaces the areas of an ordinary table watch without SLOT and replies `{epoch, revision}` after the pushes sent with the old areas, including buffered CHUNKS pushes.
Later pushes carry changes after that revision in the new areas, as described in [feed statements](../reference/feed/watch-and-slot-statements.md#returns).
If the watch needs to resync while draining the old areas, the reply precedes the resync.
On a catalog, slot, or replication watch, WATCH AREA returns INVALID_ARGUMENT and leaves the stream open. A replication watch continues streaming the whole table.
Lines sent after WATCH before its reply are read by the stream the same way.
UNWATCH replies OK after the last push, then ordinary statements resume. An ordinary subscription is removed and its configured linger policy takes effect before OK.
On a plain TCP connection, a client can end its write side after sending UNWATCH and keep reading the queued pushes and OK.
ACK has no success reply and cannot exceed the last fully sent change, progress push or accepted start position.
Schema and resync pushes never advance its bound.
Slot progress cannot pass the durable frontier or changes not yet queued ahead of it.

A decreasing ACK or one beyond the last fully sent eligible position receives INVALID_ARGUMENT and leaves the watch open.
With ACK TIMEOUT, the server attempts `TIMEOUT reason=ack_timeout` at a clean frame boundary before closing. A partial frame or stalled transport can close without an error frame.
Slot pushes stop at the persisted durable frontier. See [durable slots](../reference/feed/watch-and-slot-statements.md#notes) for ACK persistence and batching.
Slot watches can share archive catch-up on a table. Each watch sends pushes in revision order using its own filters, partitions, output credit and ACK position.
SHOW SLOTS reports the saved `acked` revision, the durable `revision`, lag, retained bytes, attachment, peer address, ACK age, loss state, filters, and owner.
The `partitions` array follows `owner` and contains one `{partition, acked, attached, peer, last_ack_ms}` map per partition, in partition number order.
Each partition's `peer` and `last_ack_ms` describe its current watch and are null while unattached. Peer visibility follows the top-level rule. ACK age is null before the watch's first accepted ACK.
The slot's `acked` is the lowest partition position.
See [SHOW SLOTS](../reference/feed/watch-and-slot-statements.md#returns) and its [notes](../reference/feed/slot-reporting.md) for when `peer` and `last_ack_ms` are null. See the [slot filter map](#slot-filter-map) for `filters.areas`.
CREATE SLOT persists its channel filter. WATCH SLOT inherits an omitted CHANNEL clause and requires an explicitly supplied set to equal the stored set, ignoring order and repeats.
Standalone CREATE SLOT and DROP SLOT accept `IF EPOCH 'epoch'` after the table name. The quoted epoch has 32 hexadecimal digits.
A different epoch returns INVALID_ARGUMENT before any slot change, including with IF EXISTS or IF NOT EXISTS. The check and slot operation address the same table object.
CHUNKS pushes use `[chunks,epoch,revision,commit_time_ms,user,schema_version,chunks,tag,txn]`.
A CHUNKS push of a commit that published a message appends `messages` after `txn`. A push of a cross-table transaction appends `messages`, possibly empty, and `txn_tables`.
Each chunk is `[cx,cy,version,form_or_null]` or `[cx,cy,cz,version,form_or_null]`; a null form represents deletion.
Forms match GET CHUNK for that exact commit and projection; later writes cannot change queued bytes.
Every nonnull form retains that chunk's producing version and time, which can precede the enclosing feed entry.
Each `chunk_changes` row contains the active chunk coordinates followed by complete before and after metadata rows.
A null metadata before row means no prior written identity, or NO BEFORE was requested. NO BEFORE encodes both block and metadata before positions as null.
Block projections preserve all metadata columns; empty metadata domains emit no metadata-change rows.
CHUNKS pushes that carry a tag or a `txn` are delivered individually, including when the watch is lagging.

A slot permits one watch per partition; a slot created without PARTITIONS has one, and `WATCH ... SLOT 's' PARTITION p, ...` holds some partitions of a partitioned slot, see [partitions](../reference/feed/partitions.md#partitions).
A watch asking for a partition another watch holds receives SLOT_BUSY, and a lost slot receives SLOT_LOST.
Manual slot watches release their claim before the terminal reply or connection closure for lost access, an ACK timeout, or an output deadline, so a new WATCH can claim it immediately.
A slot belongs to its owner; another user needs ADMIN on `*` to watch it, see [feed statements](../reference/feed/watch-and-slot-statements.md#arguments).

The `slot_areas` feature permits several areas in CREATE SLOT and adds `areas` to the SHOW SLOTS filters.

The `slot_partitions` feature advertises CREATE SLOT PARTITIONS, WATCH SLOT PARTITION, and the SHOW SLOTS `partitions` array.

The `watch_channel` feature permits `CHANNEL` in WATCH and CREATE SLOT and adds `channels` to slot filter maps.

SLOT_BUSY identifies an attached requested partition or a takeover in progress. SLOT_LOST identifies unavailable retained history, a dropped projected column or a slot removed during a watch.

`schema_filter` identifies a lost stable-ID projection, and `retention_limit` identifies retained-history overflow.
SLOT_LOST reports these values in `reason` when opening a watch or in `slot_reason` when ending an open watch with a known loss cause.
SHOW SLOTS adds `lost_reason` (null while healthy), a `filters` map, and `owner` (shown to that user and to MANAGES USERS; null otherwise or for a slot without a recorded owner).

## Slot filter map

The seven keys in the `filters` map are `area`, `areas`, `column_ids`, `columns`, `no_before`, `chunks`, and `channels`. The keys are in that order. Catalog slot records use the same map.

`area` holds the bounds when there is exactly one area and is null otherwise.
`areas` lists the distinct area bounds sorted by first coordinate and then by last coordinate, and is null when there is no area filter.
`channels` lists the distinct names in lexical order, or is null when there is no channel filter.
Projected names and IDs are aligned arrays in declared order.
Both fields are null when there is no projection.
A dropped column keeps its ID and has a null display name.
Area bounds are signed `[x0,y0,x1,y1]` in 2D or `[x0,y0,z0,x1,y1,z1]` in 3D, with inclusive endpoints.
Both flags are booleans.

See also [catalog watches](watch-catalog.md), [replication watches](watch-replication.md) and [slot takeover](slot-takeover.md).
