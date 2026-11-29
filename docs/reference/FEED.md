# WATCH, WATCH AREA, WATCH CATALOG, ACK, UNWATCH, CREATE SLOT, DROP SLOT, SHOW SLOTS, APPLY

You stream a table's committed changes and retain a consumer position with a durable slot.
A durable slot retains changes until your acknowledged position is saved.

## Examples

These examples create `feed_demo`; use a server where that table does not exist.

```cql docs-check session=main
CREATE TABLE feed_demo (kind u8) CHUNK 2 x 2
CREATE SLOT 'consumer' ON feed_demo
SHOW SLOTS ON feed_demo
```

```output
OK
OK
1)
  table = feed_demo
  name = consumer
  epoch = <epoch>
  acked = 0
  revision = 0
  lag_revisions = 0
  retained_bytes = 0
  attached = false
  peer = NULL
  last_ack_ms = NULL
  lost = false
  lost_reason = NULL
  filters:
    area = NULL
    areas = NULL
    column_ids = NULL
    columns = NULL
    no_before = false
    chunks = false
    channels = NULL
  owner = admin
  partitions:
    1) partition = 0, acked = 0, attached = false, peer = NULL, last_ack_ms = NULL
```

To watch the table from a separate terminal:

```sh docs-check-watch
chunk-cli --uri "$CHUNKDB_URI" watch feed_demo
```

```output
start <epoch>:0
change revision 1 time_ms <time-ms> user admin
  block 0 0: (absent) -> {kind = 1}
```

After the start line, write in the shell:

```cql docs-check session=main
SET BLOCK 0 0 IN feed_demo kind = 1
```

```output
1
```

Press Ctrl-C to stop the CLI watcher; it sends UNWATCH.
For a slot, start the watcher at its saved position:

```sh docs-check-replay
chunk-cli --uri "$CHUNKDB_URI" watch feed_demo --slot consumer
```

```output
start <epoch>:0
schema <epoch>:1 version 1
change revision 1 time_ms <time-ms> user admin
  block 0 0: (absent) -> {kind = 1}
```

This command replays the preceding change because the slot has not acknowledged it yet.
The CLI acknowledges a change after printing it.
After stopping that watcher, remove the slot when you no longer need its retained history:

```cql docs-check session=main
DROP SLOT 'consumer' ON feed_demo
```

```output
OK
```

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
- `PARTITIONS`: split the slot into 1 through 256 partitions by chunk, fixed at creation; see [Partitions](#partitions). Without it a slot has one partition.
- `PARTITION`: with SLOT, the partitions, numbered from 0, that a manual watch holds. A manual watch without PARTITION holds every partition of the slot.
- `PREFIX`: list only slots whose names start with this quoted text, which follows the slot-name rule.
- `epoch` is a 32-hex-digit table or catalog identity. Dropping and recreating a table changes its identity.
- `revision` is an unsigned 64-bit position. Revisions increase with committed changes and can have gaps.
- `AFTER`: resume after this position; it does not acknowledge anything.
- `TAKEOVER`: replace the slot's watcher after publishing its accepted ACK and closing its connection.
  The owner replacing its own watch needs READ; replacing another user additionally needs ADMIN on `*`.
- `ACK TIMEOUT` takes positive milliseconds and requires SLOT. The connection closes when its oldest fully sent, unacknowledged mutation expires.
- `SLOT`: retain history for this named consumer across restarts; only one watcher can hold each partition at a time. After RESTORE TABLE, an offline restore or SWAP TABLES, its next watch without AFTER starts with resync until you acknowledge a later revision.
  Its owner needs READ; another user also needs ADMIN on `*`, with or without AFTER or TAKEOVER, for as long as the watch lasts.
- `CHANNEL` accepts up to 64 quoted channel names of 1 to 63 bytes matching `[a-z_][a-z0-9_.]*`. A change qualifies when its commit publishes on any of these channels.
- `MEMBER` joins a partitioned slot's group under a quoted worker name. It requires ACK TIMEOUT and disallows PARTITION, AFTER and TAKEOVER. See [Member groups](#member-groups).
- `IF EPOCH`: require the named table to match the quoted 32-digit hexadecimal epoch from DESCRIBE or WATCH. Use it in standalone CREATE SLOT and DROP SLOT, including conditional no-ops.

## Returns

- CREATE and DROP SLOT: `OK`, including authorized conditional no-ops.
- SHOW SLOTS returns visible slot maps with `table`, `name`, `epoch`, `acked`, `revision`, `lag_revisions`, `retained_bytes`, `attached`, `peer`, `last_ack_ms`, `lost`, `lost_reason`, `filters`, `owner`, and `partitions`, in that order. MONITOR can list slots on every table.
  `filters.areas` lists the areas in coordinate order, or is null for the whole table. `filters.area` gives the only area, or is null with none or several. See [Protocol](../PROTOCOL.md#errors-and-uris) for the complete filters map.
  The owner and users with MANAGES USERS can see `owner`. Other users receive null. An authorized conditional CREATE SLOT with OWNER still checks for a matching owner, and visible migration records include their statement text.
  `partitions` lists one `{partition, acked, attached, peer, last_ack_ms}` map per partition, including partition 0 for a slot created without PARTITIONS.
- WATCH: start position, followed by change or chunks, schema, progress, or resync events.
- WATCH CATALOG: the catalog epoch and the revision it starts at, followed by catalog, progress and resync events; see [WATCH CATALOG](#watch-catalog).
- WATCH AREA: `{epoch, revision}`, after the pushes sent with the old areas, including buffered CHUNKS pushes.
  Later pushes carry changes after that revision in the new areas.
  If the watch needs to resync while draining the old areas, the reply precedes the resync.
  Read a newly watched area after this reply, and apply a pushed change only above the version you read.
- ACK: no success reply; it is accepted only inside a slot watch.
- UNWATCH: `OK` after the last push; ordinary statements can then resume.
- WATCH SLOT MEMBER also returns `generation` and the assigned `partitions`, and may end with a rebalance event.

## Errors

| Error | When | What to do |
| --- | --- | --- |
| PERMISSION_DENIED | A user with table access lacks ADMIN for slot creation or removal, or watching another user's slot or taking over another user's watch requires ADMIN on `*`. | Request access. |
| PERMISSION_DENIED | WATCH CATALOG lacks both MONITOR and ADMIN on `*`. Losing that access or losing MANAGES USERS on a catalog watch that shows users ends the watch with best-effort `reason=watch_access_lost` before the connection closes. | Check `right` and `table`, then request access. |
| BUSY | The watch limit is reached. A slot catch-up worker refusal includes `reason=slot_worker_limit` and `table`. | Close another watcher or retry later. |
| SLOT_BUSY | `reason=slot_attached` means a requested partition already has a watcher or several watches hold the requested partitions during TAKEOVER. `reason=takeover_pending` means a handoff is in progress. | Close the existing watcher, watch other partitions, or let the handoff finish. |
| SLOT_LOST | `retention_limit` means retained history is unavailable, and `schema_filter` means a projected column was dropped. An open watch ends with `reason=slot_watch_failed` and reports the underlying loss in `slot_reason` when known. Dropping the slot can also end its watch. | Rebuild state and recreate the slot. |
| INVALID_ARGUMENT reason=slot_filters | WATCH or conditional creation uses different slot filters, or conditional creation gives another OWNER or partition count. | Inherit its filters or create another slot. |
| OUT_OF_RANGE | A single slot change or schema event, as the slot's filters send it and with its ACK TIMEOUT record when set, is larger than the table's `feed_buffer_bytes`. | Increase feed_buffer_bytes before reconnecting. |
| OUT_OF_RANGE | An older slot file has insufficient space to record the first authenticated watch's user name. | Free room in the table's slot records before attaching. |
| INVALID_ARGUMENT | ACK decreases the accepted position or exceeds the last eligible position fully sent, or ACK or UNWATCH is sent outside a watch. | Acknowledge only processed events on a slot watch. |
| INVALID_ARGUMENT | WATCH AREA without an open watch, on a slot watch (`reason=slot_filters`), on a catalog or replication watch, or with axes other than the table's. An open watch keeps its areas. | Use an ordinary table watch without SLOT and give the table's axes. |
| INVALID_ARGUMENT | WATCH names a partition the slot does not have, or MIGRATE gives PARTITIONS. | Name partitions below the slot's count; create a partitioned slot outside MIGRATE. |
| INVALID_ARGUMENT | You run WATCH, CREATE SLOT or DROP SLOT on a server started with `--read-only`. | Run it on a server started without `--read-only`. |
| INVALID_ARGUMENT | You run WATCH CATALOG on a server that shares its data directory with other processes. | Watch the catalog on a server that is the only process of its data directory. |
| INTERNAL | `the catalog feed failed; watch the catalog again`: the server could not read the catalog after a change. | Watch the catalog again to receive a fresh snapshot. |
| PROTOCOL | You send another statement while streaming. | Use a separate connection. |
| NO_TABLE | The table is absent, inaccessible, or dropped, or while watching you lost READ on it, or ADMIN on `*` that your watch of a slot you do not own needs (sent best-effort before the connection closes). | Check the table and access. |
| AUTH_REQUIRED reason=user_dropped | Your user was dropped while watching; sent best-effort, and the connection closes. | Log in again as an existing user. |
| INTERNAL | The watched table was fenced or recovered. | Watch it again after [RECOVER TABLE](TABLES.md#notes), from your saved position. |
| INTERNAL | `watched table was swapped; watch it again` or `watched table was renamed; watch it again`. | Watch the table by its name after [SWAP TABLES or RENAME TO](TABLES.md#notes), from your saved position. |
| INVALID_ARGUMENT | A slot already exists without IF NOT EXISTS, or is absent for WATCH SLOT or DROP SLOT without IF EXISTS. | Check SHOW SLOTS. |
| TIMEOUT reason=ack_timeout | At a clean frame boundary, the slot watch reports an expired ACK deadline before closing. | Resume from the last applied position. |
| SLOT_BUSY | `reason=group_active` means a manual watch conflicts with a member group. `reason=member_busy` means the member name already has a watch or reservation. `reason=group_full` means no unreserved partition is available to a new member. | Release the conflicting watch or wait for its reservation to expire. |
| INVALID_ARGUMENT reason=slot_generation | The ACK generation is missing or mismatches the member's watch, or an ACK for a manual watch includes a generation. | Use the generation supplied by the current member watch. |
| INVALID_ARGUMENT | CREATE SLOT or DROP SLOT names a table with a different epoch from IF EPOCH. | Verify the intended table and its epoch before trying again. |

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
`peer` gives the sole attached watch's client as `[address]:port`, as SHOW CONNECTIONS names it. It is visible to that user, ADMIN on `*`, and MONITOR. It is null for other viewers, when the address is unknown, or when zero or several watches are attached.
`last_ack_ms` is the elapsed time in milliseconds since the most recent accepted ACK among the attached watches, or null until one of them has acknowledged.
Each partition reports the peer and ACK age of its holder. The same peer visibility rule applies. Both fields are null for an unattached partition, and the age is null until the holder accepts its first ACK.

Expiry deletions ([Expiry](TABLES.md#expiry)) are change events of user `@expire`, one per chunk. The deleted blocks have null after rows. Their before rows follow the watch's NO BEFORE option.
No user name starts with `@`, so `@expire` never names a client.

Conditional removal still checks rights and requires an existing table.
Change events contain complete before and after metadata rows when chunk columns change.
A null metadata before row means the chunk had never been written.
Metadata-only changes remain visible under block-column projections.
In both `change` and `chunks` pushes, `tag` is the commit's [write tag](../PROTOCOL.md#write-tags), a bulk value of 0 to 256 bytes, or null when absent.
Live watches and durable slot replay deliver the same tag, including slot catch-up after a restart. Each fragment kept by AREA or a partitioned watch carries the transaction's tag.
Watches have no idle timeout.
A full WATCH on a connection that already watches receives PROTOCOL and closes. Use WATCH AREA to change the areas of an ordinary watch without SLOT.
Watches without SLOT that have the same AREA set in any order, COLUMNS, NO BEFORE and CHUNKS share each projected event and its encoding. Shared events that a member has not read yet take at most `feed_buffer_bytes` per table in addition to the live feed history, divided equally among the sets.
After ordinary UNWATCH, the subscription is removed and its configured history linger begins before success returns.

Slot delivery stops at the durable frontier, including in relaxed mode.
ACK persistence is asynchronous; UNWATCH persists that watch's eligible ACK before returning.
On plain TCP, a client can send its last ACK and UNWATCH, half-close its write side, and read through OK.
When a manual slot watch ends after losing access or exceeding an ACK or output deadline, its claim is released before the terminal reply or socket closure, so reconnecting can claim it immediately. For member lifecycle rules, see [Member groups](#member-groups).
After a crash, changes can repeat.
Store the applied position atomically with your own output to prevent duplicate effects.

An ordinary CHUNKS watch or a CHUNKS watch of an unpartitioned slot lags while the server has output for it that its connection has not taken yet.
Its next pushes then merge into one `chunks` push, sent once that output is written: each chunk keeps its newest version and form, and the push takes the revision, `commit_time_ms` and `user` of the newest merged change.
Applying a merged push gives the same table state as applying each change, and its revision covers all of them.
A merged push stays within the watch's share and never spans a schema event; a watch that keeps up receives one push per change.
A commit that carries a tag or [published a message](BLOCKS.md#publish) gets its own push.
For a slot, ACK of the merged revision acknowledges every merged change; after a reconnect from an earlier ACK, the slot sends those changes again.

## Partitions

```text
CREATE SLOT 'workers' ON feed_demo PARTITIONS 4
WATCH feed_demo SLOT 'workers' PARTITION 0, 1
WATCH feed_demo SLOT 'workers' PARTITION 2, 3
```

A partitioned slot lets several consumers share one slot: each change of a chunk goes to the watch holding the chunk's partition, in revision order.
A chunk's partition never changes; it is a fixed hash of the chunk coordinates, given in [Storage format](../STORAGE_FORMAT.md#feed-slots-and-archives).
A change that touches chunks of several partitions reaches each watch with only its partitions' chunks, under the same revision. When the slot has areas, a chunk must also fall inside one of them.
A published message accompanies each matching fragment of its commit. Without AREA, the watch holding the publishing WAL frame's chunk can also receive the message when it keeps no data from the commit.
Schema, progress and resync events go to every watch.
Each partition keeps its own acknowledged position. `ACK r` raises every held partition's position to at least `r`. A watch starts at the lowest position of its partitions and skips each partition's changes at or below its position.
SHOW SLOTS `acked` is the lowest partition position; history is retained from it, and `lag_revisions` and `retained_bytes` count from it.
A partition that no watch acknowledges therefore holds history for the whole slot: once that history exceeds the slot's retained byte limit (`--slot-max-bytes`), the whole slot is lost.
A partition is held by one watch at a time. TAKEOVER reserves all requested partitions before replacing their holder. It returns SLOT_BUSY before replacing a watch if several watches hold the requested partitions or another takeover has reserved any of them.
A restore or SWAP TABLES marks every partition to resync; a watch starts with resync while any of its partitions has the mark.
MIGRATE does not create partitioned slots.
A table's slot records hold at most 1024 slots in 1 MiB, and a partition takes 9 bytes of them, so about 450 slots of 256 partitions fill them; CREATE SLOT beyond that answers OUT_OF_RANGE.

### Member groups

With a slot of two or more partitions, start one WATCH per worker connection using a unique member name.

```cql
WATCH feed_demo SLOT 'workers' MEMBER 'worker_a' ACK TIMEOUT 30000
WATCH feed_demo SLOT 'workers' MEMBER 'worker_b' ACK TIMEOUT 30000
```

The server assigns the partitions. The WATCH reply contains `epoch`, `revision`, a bulk string `generation` and the sorted list `partitions`. Quote the generation from the latest WATCH reply in `ACK revision GENERATION 'token'`. Each writer incarnation uses fresh generations, so a buffered ACK from before a restart is rejected.
UNWATCH leaves the group. A watch with an unacknowledged mutation times out after the configured interval from the oldest fully sent mutation. If the connection drops first, the server reserves its assignment for the configured interval from detection of the disconnect. A disconnect detected after the ACK deadline ends the watch without a second reservation interval. Both deadlines use the server's monotonic clock. ACK TIMEOUT accepts 1 through 2147483647 milliseconds for members.
Pending member output has a write-progress deadline of `--client-io-timeout-ms`, even before the first mutation is fully sent. The server treats a stalled transport as a disconnect and suspends the deadline when it pauses writes for rebalance. A disconnect after a successful WATCH reply can reserve the member's share even before the server sends the first feed frame.

When a member's share changes, its old watch saves accepted ACKs and sends `[rebalance, epoch, revision]` before returning to ordinary statements. The revision is the lowest saved position of that watch's previous partitions. If the socket cannot send the push at a frame boundary immediately, it closes. Use the same member name and timeout to WATCH again within the timeout interval. Its next WATCH identifies its current assignment and generation.

One watch owns a partition at a time. The new watch starts from the saved position of each partition and sees that partition's changes in increasing revision order. Unacknowledged changes can replay, including on partitions the member keeps. ACKs from the old watch cannot advance the new watch.
The group keeps its assignments in memory. After restart, workers join again and resume from the persisted per-partition positions.
Manual watches and group members use a slot at different times. The number of members is bounded by the partitions available to the group. A disconnected reservation can temporarily reduce that capacity. SHOW SLOTS reports saved positions and live holders, so a reserved partition can appear unattached.

## WATCH REPLICATION

`WATCH t REPLICATION [AFTER epoch revision]` streams one table in commit order with the bytes and identities needed by a mirror.
The watch requires REPLICATION on `*`, independent of table rights. Revoking REPLICATION ends the watch with a best-effort `PERMISSION_DENIED reason=watch_access_lost right=REPLICATION table=*`.
HELLO advertises `replication_watch`. The only option is AFTER. Replication uses live history and the configured watch linger interval.

The reply is `{epoch, revision}`. AFTER resumes after a retained position. AFTER at revision 0 in the same epoch also works when capture started before the table's first commit or schema change, including tables created above revision 0.
A position outside retained replication history produces `resync`. Stop applying and establish a new baseline. Replication history is lost on primary restart. Backup and WAL archive restore create a writable table in a new epoch. See [Resume or rebuild](../REPLICATION.md#resume-or-rebuild).
Starting a new replication capture on a populated primary establishes a fresh cut, including when ordinary watches kept their own history. On a follower, capture starts at its current revision.

| Push | Payload |
| --- | --- |
| `[replication, epoch, revision, commit_time_ms, user, schema_version, chunks, tag, txn, txn_tables]` | Every commit that took a revision, including one with no value changes. `tag`, `txn` and `txn_tables` are null for these single-table commits. |
| `[schema, map]` | The ordinary schema map plus `checks` and `step`, before commits at that schema version. |
| `[collect, epoch, revision, chunks]` | The empty chunk boundary recorded by checkpoint collection. Each item is `[cx, cy, version, commit_time_ms]` in 2D and `[cx, cy, cz, version, commit_time_ms]` in 3D. |
| `[compact, epoch, revision, before]` | Tombstone compaction's effective exclusive version bound. |
| `[progress, epoch, revision]` and `[resync, epoch, revision, parent_epoch, fork_revision]` | Standard WATCH progress and resync. |

Each commit chunk is `[cx, cy, version, kind, data]` in 2D and `[cx, cy, cz, version, kind, data]` in 3D. Its version equals the commit revision.
`form` carries the complete GET CHUNK form for writes captured with a whole-chunk preimage, including transactions. A null form means the write left the chunk empty.
`rows` carries `[blocks, chunk_row]` for writes captured with a one-row preimage. Each block is `[x, y, after]` or `[x, y, z, after]`, with signed absolute coordinates and a full row or null on deletion.
`chunk_row` is the full chunk-column row on change, including initialization, or null when unchanged.
Each value in a row is a bulk string in [parameter encoding](../PROTOCOL.md#parameters), or RESP3 null. Rows follow schema order.

`checks` lists the current check names and expressions. `step` is the array of changes that produced this version, in history order within each column domain.
Column changes carry `kind`, `column_id` and `default`. The default uses parameter bytes when present and null otherwise. `retype` also carries `conversion` (`exact`, `clamp`, `default` or `truncate`).
Kinds are `add`, `drop`, `rename`, `retype`, `attributes`, `add_check`, `drop_check`, and the chunk-column forms of column changes prefixed with `chunk_`.
Check changes carry `kind` and a `check` map with `name` and `expression`.

Collection and compaction have their own ordered feed revisions. The collected chunk's `version` and `commit_time_ms` remain those of the write that emptied it.
Collection is visible when the durable deletion boundary is published. The `compact` bound is clamped to at most one past the completed revision sampled for the compaction.
If collection or compaction succeeds but its feed entry cannot be recorded, replication watches receive `resync`. An AFTER at or below the affected cut also receives `resync`.
Replication commit pushes are delivered individually. Ordinary and replication history share the table's feed memory budget and count toward the server-wide `--feed-total-bytes` limit when set. An entry can exceed the budget for one representation while the other is retained. A watch that exceeds its available history or output budget may receive `resync`.

## WATCH CATALOG

WATCH CATALOG streams changes to tables, columns, indexes, users, grants and slots.
It needs MONITOR or ADMIN on `*`; users, grants and slot owners appear only with MANAGES USERS.
The reply is `{epoch, revision}`: the catalog epoch, and the catalog revision the watch starts at; one revision of an epoch names one catalog state.
Without `AFTER`, the first push is a catalog snapshot with one `create` per available visible table, user and slot.
Each catalog statement that reaches its decision takes the next revision when it ends, including one that then changed nothing or failed.
A statement refused or cancelled before its decision takes no statement revision.
An event carries what a statement changed, under its revision; it can also carry changes of statements that ended at the same time.
When no visible change is pending, `[progress, epoch, revision]` advances the watch to the latest known revision.
A progress push or a later visible change can advance past several revisions that changed nothing the watch can see.
An event is `[catalog, epoch, revision, commit_time_ms, user, events, txn, whole]`, with `txn` null. `whole` is true when a snapshot includes every table identity. Changes and snapshots with unread table identities carry false. A snapshot captures name-to-epoch membership together, including when a rename races the read. `user` names the user whose statement sent the event, and is null in snapshots and for watches without MANAGES USERS.
Each entry of `events` is a map of `kind` (`table`, `user` or `slot`), `action` (`create`, `alter` or `drop`), `name`, `table` (the table of a slot, null otherwise) and `data`, the object after the change, null for `drop`.
A table's `data` is its DESCRIBE map without `revision`, so changes to columns, CHECK constraints, indexes and options appear as `alter`. CREATE INDEX adds the index to the table record and DROP INDEX removes it.
A user's `data` is its SHOW USERS map, so GRANT and REVOKE appear as `alter` of the user; a table rename or drop also changes the users whose grants follow it.
A slot's `data` carries its `owner` and its SHOW SLOTS `filters` map, including `area`, `areas` and `channels`.
Resuming a catalog position saved before `channels` was added sends a resync and a fresh catalog snapshot.
Changes to a slot's position, lag or loss state leave its catalog record as it was.
RENAME TO appears as `drop` of the old name and `create` of the new one, SWAP TABLES as `alter` of both names.
A table that cannot be read without waiting, such as one ALTER TABLE is reopening or one that is fenced, keeps its published records; its changes follow in a later event.
The server keeps at most `--feed-buffer-bytes` (default 67108864) of catalog events for all catalog watches together; a table's `feed_buffer_bytes` does not apply.
A watch further behind receives `[resync, epoch, revision, null, null]` and then a fresh catalog snapshot.
Catalog watches count against `--max-watches`, and a connection that already watches cannot start another watch.
With the directory feature `catalog_revision`, which new directories have, the epoch and revision survive restarts.
Without the feature, each start has a new epoch.
WATCH CATALOG requires a read-write server with exclusive access to its data directory.
`AFTER epoch revision` continues from your last event or progress: with the current epoch and the current revision, or a revision the server still holds, it sends only later events.
With another epoch or revision it sends `resync` and then a fresh catalog snapshot. After a restart only the current revision continues.
A start after a crash during a catalog statement moves to the next revision, and a restored backup starts a new epoch.
A change across restarts to the user records or to `--feed-buffer-bytes` or `--slot-max-bytes` makes a watch at the old position rebuild its catalog.
AFTER resumes the view the watch had: after MANAGES USERS of its user changed, watch without AFTER, since the server cannot tell.
A filesystem rollback or a cold copy of the data directory keeps the epoch: a consumer that was away from such a directory must watch without AFTER.
`CATALOG` after WATCH is a keyword: new tables cannot be named `catalog`, and a table of that name made before cannot be watched.
The watch ends when the user loses MONITOR and ADMIN on `*`, or MANAGES USERS when it shows users.
UNWATCH ends the catalog stream.
WATCH AREA receives INVALID_ARGUMENT and leaves the catalog stream open.

## APPLY

`APPLY $1` writes one replication push into the follower table whose epoch the push names, keeping the supplied epoch, revision, chunk versions and commit time.
The WAL frames and live WATCH event carry the user supplied in the push.
APPLY needs REPLICATION and is refused inside a transaction and on a `--read-only` server.
The application supplies `$1` as the RESP3 bytes of a `replication` or `progress` push, up to `--feed-buffer-bytes` and 1048576 values. An application can obtain these pushes from [WATCH REPLICATION](#watch-replication). APPLY rejects schema, maintenance and `resync` pushes. The application must stop at a gap before applying later pushes.
A `replication` push is `[replication, epoch, revision, commit_time_ms, user, schema_version, chunks, tag, txn, txn_tables]`, with `tag` and `txn` null.
APPLY accepts the nine-field single-table form with `txn_tables` omitted.
When present, `txn_tables` must be null or an array containing only the name of the follower selected by `epoch`.
Each chunk is `[cx, cy(, cz), version, kind, data]` with `version` equal to `revision`.
Kind `form` carries the chunk's form after the commit, or null when the commit left it empty; kind `rows` carries `[blocks, chunk_row]`, each block `[x, y(, z), row]` with the row's values in column order as bulk strings in their [parameter encoding](../PROTOCOL.md#parameters), null for NULL, or null for a deleted block, and `chunk_row` the chunk columns the same way, or null when unchanged.
A `progress` push, `[progress, epoch, revision]`, raises the follower's revision.
The reply is `applied` or `skipped`. A push at or below the follower's applied position is skipped after admission to the follower.
On a fenced follower, including one with a failed snapshot generation publication, APPLY returns INTERNAL until recovery, even for pushes at revisions already visible in memory.
Every chunk of a push commits at its revision, whole or not at all, and is durable when APPLY answers, in every durability mode.
After a restart the follower's revision is its last applied commit; progress applied since is not kept.
A commit applies whatever the follower's `--txn-max-written-chunks`; the follower's `var_max_chunk_bytes` must be at least the primary's.
A follower's checkpoints do not collect its empty chunks.

A follower is made with `CREATE TABLE f (...) WITH follower = 'epoch'`, the primary table's epoch, for a primary table without commits or schema changes.
It requires the `feed_slots` table feature for WAL user metadata.
It refuses SET BLOCK, DELETE BLOCK, SET CHUNK, ALTER TABLE column and check changes, COMPACT TOMBSTONES and CREATE SLOT with `INVALID_ARGUMENT reason=follower`.
After [PROMOTE TABLE](TABLES.md#manual-promotion), pushes for the old epoch receive NO_TABLE when no other table of that epoch exists. Re-establish replication from the new primary's epoch.
MIGRATE also refuses ALTER TABLE and CREATE SLOT steps on a follower.
Reads, WATCH, DROP TABLE, RENAME TO and ALTER TABLE SET of options work.
A data directory holds one table per epoch, so a follower and its primary are on different servers.
A second table of an epoch is refused with `INVALID_ARGUMENT reason=epoch_in_use` even while the existing table is fenced.

| Error | When |
| --- | --- |
| NO_TABLE | No table has the push's epoch. |
| INVALID_ARGUMENT `reason=not_follower` | The table of that epoch is not a follower. |
| INVALID_ARGUMENT `reason=apply` | A chunk's version is not the push's revision, a form does not carry its revision and commit time, a row has the wrong number of values, or a block lies in another chunk. |
| INVALID_ARGUMENT | The push is malformed, NULL, or of a kind APPLY does not take, such as `resync` or `schema`. |
| INVALID_ARGUMENT | `txn_tables` is present and is neither null nor a list naming only the follower selected by `epoch`. |
| SCHEMA_MISMATCH | The push or a form has another schema version than the follower. |
| PERMISSION_DENIED | You lack REPLICATION. |
| DISK_FULL | The push would advance the follower while the server's free-space floor or the follower's file byte limit refuses writes. |
| INTERNAL | The follower is fenced. Run RECOVER TABLE or restart the writer before resending the push. |

A refused push changes nothing.
Retry a commit after a confirmed rollback using the same push.
After OUTCOME_UNKNOWN, recover the table or restart before retrying.

## Limits

Defaults are 64 watches, 67108864 live feed bytes per table, and 1073741824 retained bytes per slot.
Each watch queues output within its share, the table's `feed_buffer_bytes` divided among the table's watches.
A slot change larger than its share waits until the watch has sent its earlier output, then takes its turn, in arrival order, for a separate table pool of `feed_buffer_bytes`.
While it waits, the watch sends no progress events.
The server closes a connection sending any event larger than its share, including schema, progress and resync events, when no byte of it is written for `--client-io-timeout-ms`, which frees the pool; on TLS each completed record of up to 16 KiB counts as written.
It reads no ACK until less than the watch's share of that change is unsent, so set ACK TIMEOUT above the time your connection needs to receive `feed_buffer_bytes`.
Ordinary history lingers for 30000 ms after the last watch; slots keep history active independently.
See [Change feed](../CHANGE_FEED.md) and [Resume a consumer](../FEED_RESUME.md) for overflow and recovery.

Takeover closes the old watcher with best-effort `KILLED reason=slot_takeover`.
It preserves only received, validated ACKs; delivered but unacknowledged events replay for the replacement.
An authorized TAKEOVER can replace a watch as soon as its WATCH success reply arrives, even before its first push.
A WATCH that overlaps a pending takeover reservation receives `SLOT_BUSY reason=takeover_pending`.
TAKEOVER can also return that reason while the holder is preparing its WATCH success reply or returning its connection after UNWATCH.
A partial frame or pinned TLS retry closes without injecting an error inside the frame.

A failure after slot metadata replacement returns `OUTCOME_UNKNOWN stage=slot_records`.
Recover the table before retrying; its ACK or slot change may already be published.

CREATE SLOT requires `feed_slots`, persisted filters require `slot_filters`, and two or more partitions require `slot_partitions`.
[Enable missing features](TABLES.md#feature-activation) before creating a slot. These commands never enable features implicitly.
