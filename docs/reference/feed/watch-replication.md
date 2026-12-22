# WATCH REPLICATION

`WATCH t REPLICATION [AFTER epoch revision]` streams one table in commit order with the bytes and identities needed by a mirror.
The watch requires REPLICATION on `*`, independent of table rights. Revoking REPLICATION ends the watch with a best-effort `PERMISSION_DENIED reason=watch_access_lost right=REPLICATION table=*`.
HELLO advertises `replication_watch`. The only option is AFTER. Replication uses live history and the configured watch linger interval.

The reply is `{epoch, revision}`. AFTER resumes after a retained position. AFTER at revision 0 in the same epoch also works when capture started before the table's first commit or schema change, including tables created above revision 0 and `relaxed` tables that recovered empty after a crash.
A position outside retained replication history produces `resync`. Stop applying and establish a new baseline. Replication history is lost on primary restart. Backup and WAL archive restore create a writable table in a new epoch. See [Resume or rebuild](../../REPLICATION.md#resume-or-rebuild).
Starting a new replication capture on a populated primary establishes a fresh cut, including when ordinary watches kept their own history. On a follower, capture starts at its current revision.

On a `relaxed` primary, a commit can reach the relay before its WAL frame or checkpoint is persisted. A follower that durably applies the commit can retain it after the primary loses it in a crash. See [Replication durability](../../durability/replication-watch.md).

| Push | Payload |
| --- | --- |
| `[replication, epoch, revision, commit_time_ms, user, schema_version, chunks, tag, txn, txn_tables]` | Every commit that took a revision, including one with no value changes. `tag` is null. `txn` and `txn_tables` are null except for a cross-table transaction. |
| `[schema, map]` | The ordinary schema map plus `checks`, `step`, `block_schema` and `chunk_schema`, before commits at that schema version. |
| `[collect, epoch, revision, chunks]` | The empty chunk boundary recorded by checkpoint collection. Each item is `[cx, cy, version, commit_time_ms]` in 2D and `[cx, cy, cz, version, commit_time_ms]` in 3D. |
| `[compact, epoch, revision, before]` | Tombstone compaction's effective exclusive version bound. |
| `[progress, epoch, revision]` and `[resync, epoch, revision, parent_epoch, fork_revision]` | Standard WATCH progress and resync. |

Each commit chunk is `[cx, cy, version, kind, data]` in 2D and `[cx, cy, cz, version, kind, data]` in 3D. Its version equals the commit revision.
For a cross-table transaction `txn` is the integer ID from COMMIT's reply and `txn_tables` lists `[table, epoch]` for every table it changed, in name order. Each of those tables sends its own push with the same pair on its own stream. Hold the stream at that push until the push of every listed epoch arrived, then send them together with [APPLY GROUP](apply.md#apply-group).
`form` carries the complete GET CHUNK form for writes captured with a whole-chunk preimage, including transactions. A null form means the write left the chunk empty.
`rows` carries `[blocks, chunk_row]` for writes captured with a one-row preimage. Each block is `[x, y, after]` or `[x, y, z, after]`, with signed absolute coordinates and a full row or null on deletion.
`chunk_row` is the full chunk-column row on change, including initialization, or null when unchanged.
Each value in a row is a bulk string in [parameter encoding](../../protocol/parameters.md#parameters), or RESP3 null. Rows follow schema order.

`checks` lists the current check names and expressions. `step` is the array of changes that produced this version, in history order within each column domain.
Column changes carry `kind`, `column_id` and `default`. The default uses parameter bytes when present and null otherwise. `retype` also carries `conversion` (`exact`, `clamp`, `default` or `truncate`).
Kinds are `add`, `drop`, `rename`, `retype`, `attributes`, `add_check`, `drop_check`, and the chunk-column forms of column changes prefixed with `chunk_`.
Check changes carry `kind` and a `check` map with `name` and `expression`.
`block_schema` and `chunk_schema` are the binary schema histories through this version, as [WATCH CATALOG](watch-catalog.md) sends them. [APPLY](apply.md#schema-collection-and-compaction) continues the follower's history with them.

Collection and compaction have their own ordered feed revisions. The collected chunk's `version` and `commit_time_ms` remain those of the write that emptied it.
Collection is visible when the durable deletion boundary is published. The `compact` bound is clamped to at most one past the completed revision sampled for the compaction.
If collection or compaction succeeds but its feed entry cannot be recorded, replication watches receive `resync`. An AFTER at or below the affected cut also receives `resync`.
Replication commit pushes are delivered individually. Ordinary and replication history share the table's feed memory budget and count toward the server-wide `--feed-total-bytes` limit when set. An entry can exceed the budget for one representation while the other is retained. A watch that exceeds its available history or output budget may receive `resync`.

[Feed reference index](../FEED.md)
