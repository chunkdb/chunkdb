# Replication feed

`WATCH t REPLICATION` streams everything a mirror needs to keep a copy of table `t` identical to the primary: same epoch, revisions, chunk versions, values, tombstones and schema (DESIGN-2.0 F3, #146 box 3).
[APPLY](REPLICATION_APPLY.md) (box 4) accepts the pushes of this stream or pushes supplied externally. Existing watches keep their documented push shapes. The follower program comes after 2.0.

## Statement

`WATCH t REPLICATION [AFTER epoch revision]` needs the REPLICATION server right (granted ON *); READ on `t` is not required.
AFTER is its only option. A mirror needs the whole table.
HELLO adds feature `replication_watch`.
The reply is `{epoch, revision}` as for WATCH. AFTER resumes within a continuous interval of replication capture, and a position the live history no longer holds receives `resync` and requires a new baseline.
A new capture on a primary with existing history uses a fresh clock revision as its lower bound, since an unobserved collection can occur at an otherwise unchanged data revision. Followers start capture at their current revision because their checkpoints keep empty chunks and only APPLY advances their revisions.
`AFTER epoch 0` continues on a table with no commit and no schema change, whatever its revision: a new table's clock starts at the directory's version floor, so its revision can be above 0 before its first commit.
With the planned follower restore, the program would start the replication watch before BACKUP to retain the cut, then resume `AFTER epoch cut`. Existing backup and WAL archive restores create a new epoch. See [Resume or rebuild](../REPLICATION.md#resume-or-rebuild).
Durable gap-free delivery through slots is not part of this box: a mirror that must survive primary restarts without a copy uses a slot when slots accept REPLICATION (later, if needed).

## Pushes

One push per commit, in commit order, with every chunk the commit changed:

`[replication, epoch, revision, commit_time_ms, user, schema_version, chunks, tag, txn, txn_tables]`

The sender uses ten fields, with a null `tag`. `txn` and `txn_tables` are null except for a [cross-table transaction](#group-pushes).
APPLY also accepts its original nine-field single-table form, which omits `txn_tables`.
With a null `txn`, `txn_tables` must be null or an array containing only the name of the follower selected by `epoch`.
The sender uses null for single-table commits so they can apply to a follower with a different name.
`PUBLISH` messages are carried by ordinary `change` and `chunks` pushes (see [messages](MESSAGES.md)).

Every commit that took a revision is sent, also one whose writes changed no value: each chunk it wrote is listed, since the chunk took the revision as its version.
Each chunk is `[cx, cy(, cz), version, kind, data]`:
- `version` is the chunk's version after the commit, which equals `revision` (A6).
- `kind` `form`: `data` is the chunk's complete form after the commit, as GET CHUNK returns it, or null when the commit left the chunk empty. Used when the feed captures a whole-chunk preimage, including SET CHUNK, transactions, conditional chunk writes and writes captured for a simultaneous CHUNKS watch.
- `kind` `rows`: `data` is `[blocks, chunk_row]`: the blocks the commit wrote `[x, y(, z), after]` with full rows in schema order (null for a deleted block), and the chunk-column row after the commit (null when unchanged). Each value is a bulk string in its parameter encoding (PROTOCOL.md, Parameters), null for NULL. A RESP3 double would lose a NaN's sign and payload. Used for SET BLOCK and DELETE BLOCK captured with a one-row preimage.
Before rows are not sent: a mirror at the previous revision already has them.

Other pushes on the same stream:
- `[schema, map]` before the first change at a new schema version. The [feed reference](../reference/feed/watch-replication.md#watch-replication) defines the column maps, `epoch`, `checks` and `step`, and the binary histories `block_schema` and `chunk_schema` that APPLY uses.
- `[collect, epoch, revision, chunks]`: a checkpoint published an empty chunk boundary, with `[cx, cy(, cz), version, commit_time_ms]` as its tombstone records it. A follower never collects on its own.
- `[compact, epoch, revision, before]`: COMPACT TOMBSTONES dropped deletion identities older than the effective `before` bound. The event takes its revision after the statement reopened the table, as a schema step does, so it covers the unused revisions a reopening skips.
- `[progress, epoch, revision]` and `[resync, epoch, revision, parent_epoch, fork_revision]` as for WATCH.

### Group pushes

A cross-table commit emits one ten-field `replication` push for each table it changed. Every member carries the same nonzero u64 source `txn` and the same `txn_tables` array of `[source_table, epoch]` pairs for all changed tables. Each epoch is a nonzero 32-hex-digit store ID. Names and epochs are unique within the array, which is ordered by source table name. A written table whose values did not change has no push and is not listed, except the one that takes a revision for a request ID or a message when nothing changed. Each push carries its own epoch, revision, schema version and chunks. The replication client buffers these pushes and sends them together as the consecutive bulk parameters of `APPLY GROUP $1 $2 ...`.

Ordinary `change` and `chunks` pushes carry the ID in their `txn` element and append `txn_tables` after `messages`, which is then present even when empty. Clients that read by position and ignore trailing elements keep working, and commits of one table keep their bytes, also those with a request ID.

The writer selects the changed chunks of every table before it builds the first frame, so the first frame of each table can hold the complete set in its [TXN TLV](../storage-format/wal-tlvs.md). The live sender and slot replay read the identity from that frame. The TLV survives the installation that removes GROUP, so a slot resumes with the same identity after a restart. `commit_groups` owns it: every table that can hold a grouped frame already has the feature. The 65535-byte metadata area bounds one transaction to 512 changed tables.

## WATCH CATALOG marker

The eighth element, `whole`, is true for a catalog snapshot with complete table membership. The reader captures the name-to-table mapping under one catalog lock, so a concurrent rename never omits the table’s epoch. The ninth element distinguishes `snapshot`, `delta`, and `incomplete`. Only `snapshot` permits APPLY CATALOG to drop followers whose epochs are absent. Slot records may temporarily be absent. APPLY CATALOG requires the string marker to distinguish incomplete snapshots from deltas.

## Capture

The writer path is unchanged: SET BLOCK keeps its one-row preimage, chunk writes their whole-chunk preimage.
The sender uses the existing WAL replay to encode chunk forms and parameter rows. It reuses a changed block's decoded values for the ordinary `change` push.
The encoded frame is shared by every replication watch of the table. Ordinary and replication entries have separate histories and share the live feed budget. An oversized decoded entry makes a gap in its own history. The sender skips ordinary row expansion while only replication history is needed. Replication encoding is active while watched, or while the last replication watch's history lingers with no other subscriptions.

For a replication watch the decoder lists every chunk a frame wrote, changed or not, and a commit whose writes changed no value is sent rather than dropped as an empty change.
Collection and COMPACT TOMBSTONES append a feed entry after the coordinate-index decision. They take separate clock revisions while replication capture is enabled, so a resume after the last data revision can still receive the maintenance event. Before reserving a revision, maintenance publishes a bound for the sender and then releases the feed lock. The sender merges maintenance and writes in order, including during a store reopen. If an entry cannot be recorded, replication watchers resync and the ordinary slot frontier continues independently.
Schema entries take a revision on the live ring. The replication stream has a push with `checks` and `step` for each version, including intermediate versions introduced in one reopen.

Deletes by expiry (E8, `expire_column`, #279) use the chunk path, so they arrive as `form` chunks with `user` `@expire`. Followers receive these deletions through APPLY.

## What waits elsewhere

- `tag` is null in this stream. The ordinary feed delivers it.
- A replication slot, for delivery that survives a primary restart without a new baseline.

## Costs

The writer uses the ordinary WATCH capture path. An empty checkpoint checks for a replication feed under its existing publication lock.
With replication capture, the sender encodes and retains one shared replication frame per commit. A collection also reserves a clock position and enqueues a bounded frame under the existing checkpoint publication lock.

## Tests

Protocol: rights (REPLICATION needed, READ alone refused), refused filters, push shapes for SET BLOCK, DELETE BLOCK, SET CHUNK, a transaction over several chunks, chunk columns, schema steps, collection and COMPACT TOMBSTONES, AFTER and resync.
The wire round trip decodes actual sender output with the documented APPLY commit parser shape and checks GET CHUNK bytes and versions.
The two-table mirror forwards the original WATCH CATALOG and WATCH REPLICATION frames. It covers `rows` for plain SET and DELETE and `form` for expiry and multi-chunk transactions sent to APPLY GROUP. It compares state, ordinary change frames and replication identities across a follower restart. A second mirror test covers transactions that write both tables, schema changes, collection and compaction.
