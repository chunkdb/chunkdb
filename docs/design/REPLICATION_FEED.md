# Replication feed

`WATCH t REPLICATION` streams everything a mirror needs to keep a copy of table `t` identical to the primary: same epoch, revisions, chunk versions, values, tombstones and schema (DESIGN-2.0 F3, #146 box 3).
`APPLY` (box 4) consumes it; the follower program comes after 2.0.

## Statement

`WATCH t REPLICATION [AFTER epoch revision]` needs the REPLICATION server right (granted ON *); READ on `t` is not required.
It takes no AREA, COLUMNS, NO BEFORE, CHUNKS or SLOT: a mirror needs the whole table.
HELLO adds feature `replication_watch`.
The reply is `{epoch, revision}` as for WATCH; AFTER follows the ordinary resume rules, and a position the live history no longer holds receives `resync` (the mirror then copies the table again).
`AFTER epoch 0` continues on a table with no commit and no schema change, whatever its revision: a new table's clock starts at the directory's version floor, so its revision can be above 0 before its first commit.
A follower seeded from a backup resumes `AFTER epoch cut`; the program starts the replication watch before BACKUP, so the cut stays in the live history.
Durable gap-free delivery through slots is not part of this box: a mirror that must survive primary restarts without a copy uses a slot when slots accept REPLICATION (later, if needed).

## Pushes

One push per commit, in commit order, with every chunk the commit changed:

`[replication, epoch, revision, commit_time_ms, user, schema_version, chunks, tag, txn, txn_tables]`

The sender uses ten fields, with `tag` and `txn` null for the current single-table APPLY.
APPLY also accepts its original nine-field single-table form, which omits `txn_tables`.
When present, `txn_tables` must be null or an array containing only the name of the follower selected by `epoch`.
The sender uses null for single-table commits so they can apply to a follower with a different name.

Every commit that took a revision is sent, also one whose writes changed no value: each chunk it wrote is listed, since the chunk took the revision as its version.
Each chunk is `[cx, cy(, cz), version, kind, data]`:
- `version` is the chunk's version after the commit, which equals `revision` (A6).
- `kind` `form`: `data` is the chunk's complete form after the commit, as GET CHUNK returns it, or null when the commit removed the chunk. Used for chunk-level writes (SET CHUNK, transactions, conditional chunk writes), whose preimage the feed already captures whole.
- `kind` `rows`: `data` is `[blocks, chunk_row]`: the blocks the commit wrote `[x, y(, z), after]` with full rows in schema order (null for a deleted block), and the chunk-column row after the commit (null when unchanged). Each value is a bulk string in its parameter encoding (PROTOCOL.md, Parameters), null for NULL: a RESP3 double would lose a NaN's sign and payload, and a follower must hold the primary's bytes. Used for SET BLOCK and DELETE BLOCK, whose preimage is one row; no whole-chunk copy is forced on the writer.
Before rows are not sent: a mirror at the previous revision already has them.

Other pushes on the same stream:
- `[schema, map]` before the first change at a new schema version: the DESCRIBE column maps plus `epoch`, so APPLY finds the table without a name, `checks` and `step`, the schema change that produced the version (`add`, `drop`, `rename`, `retype`, `attributes`, `add_check`, `drop_check`, `chunk_*`) with the column id it touched, so a mirror replays the same history and keeps the same `schema_version`.
- `[collect, epoch, revision, chunks]`: empty chunks a checkpoint collected, each `[cx, cy(, cz), version, commit_time_ms]` as its tombstone records them. `revision` is the maintenance event's position in the replication stream. A follower never collects on its own.
- `[compact, epoch, revision, before]`: COMPACT TOMBSTONES dropped deletion identities older than `before`.
- `[progress, epoch, revision]` and `[resync, epoch, revision, parent_epoch, fork_revision]` as for WATCH.

### Group pushes (planned)

A multi-table commit will emit one ten-field `replication` push for each table it wrote. Every member carries the same nonzero u64 source `txn` and the same `txn_tables` array of `[source_table, epoch]` pairs for all written tables. Each epoch is a nonzero 32-hex-digit store ID. Both names and epochs are unique within the array, which is ordered by source table name. Each push carries its own epoch, revision, schema version and chunks. The replication client buffers these pushes and sends them together as the consecutive bulk parameters of `APPLY GROUP $1 $2 ...`.

The receiver requires exact equality between the member frame epochs and the declared epoch set. It resolves each follower by epoch, so the source name is descriptive and a different local name can still mirror that epoch. The single-table sender emits null `txn` and `txn_tables`. Group output depends on live commit groups and replay of their checked WAL members (#136).

## WATCH CATALOG marker

WATCH CATALOG carries an eighth element as a bulk string. `snapshot` authorizes APPLY CATALOG to drop followers whose epochs the inventory omits. Changes carry `delta`. The initial or replacement inventory waits for readable table and slot records, so consumers that ignore the marker can still rebuild from a complete snapshot. APPLY CATALOG refuses earlier boolean markers and `incomplete` inventories.

## Capture

The writer path is unchanged: SET BLOCK keeps its one-row preimage, chunk writes their whole-chunk preimage.
The sender decodes each frame once more for a replication watcher: chunk frames into a form (the CHUNKS encoder), block frames into after rows (already decoded for `change`).
The encoded frame is shared by every replication watch of the table, like an unfiltered change.
Without a replication watch nothing is decoded or encoded for it.

For a replication watch the decoder lists every chunk a frame wrote, changed or not, and a commit whose writes changed no value is sent rather than dropped as an empty change.
Collection and COMPACT TOMBSTONES append a replication feed entry at a separate clock revision while replication capture is enabled. Ordinary WATCH does not carry these maintenance entries.
Schema entries already take a revision on the live ring; they gain `checks` and `step`.

## What waits elsewhere

- `txn` and `tag` stay null until #136 puts group ids and tags into WAL frames.
- Deletes by expiry (E8, `expire_column`, #279) are ordinary commits of user `@expire` through the chunk path, so they arrive as `form` chunks with `user` `@expire`; a follower deletes nothing on its own and applies them.
- `APPLY`, follower tables and their refusals are box 4.

## Costs

Block writes use the ordinary WATCH capture path. Empty checkpoints check for replication capture under their existing publication lock.
With replication capture, the sender encodes one shared frame per commit. Collection also reserves a clock position and enqueues its frame under the checkpoint publication lock.

## Tests

Protocol: rights (REPLICATION needed, READ alone refused), refused filters, push shapes for SET BLOCK, DELETE BLOCK, SET CHUNK, a transaction over several chunks, chunk columns, schema steps, collection and COMPACT TOMBSTONES, AFTER and resync.
The two-table APPLY mirror test forwards the original WATCH CATALOG and WATCH REPLICATION frames. It covers `rows` for plain SET and DELETE, `form` for a transaction and expiry, and compares state and emitted replication identities across a follower restart. The full test needs group replication and follower replay of schema and collection pushes.
