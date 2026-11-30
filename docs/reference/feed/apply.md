# APPLY

`APPLY $1` writes one replication push into the follower table whose epoch the push names, keeping the supplied epoch, revision, chunk versions and commit time.
The WAL frames and live WATCH event carry the user supplied in the push.
APPLY needs REPLICATION and is refused inside a transaction and on a `--read-only` server.
The application supplies `$1` as the RESP3 bytes of a `replication` or `progress` push, up to `--feed-buffer-bytes` and 1048576 values. An application can obtain these pushes from [WATCH REPLICATION](watch-replication.md#watch-replication). APPLY rejects schema, maintenance and `resync` pushes. The application must stop at a gap before applying later pushes.
A `replication` push is `[replication, epoch, revision, commit_time_ms, user, schema_version, chunks, tag, txn, txn_tables]`, with `tag` and `txn` null.
APPLY accepts the nine-field single-table form with `txn_tables` omitted.
When present, `txn_tables` must be null or an array containing only the name of the follower selected by `epoch`.
Each chunk is `[cx, cy(, cz), version, kind, data]` with `version` equal to `revision`.
Kind `form` carries the chunk's form after the commit, or null when the commit left it empty; kind `rows` carries `[blocks, chunk_row]`, each block `[x, y(, z), row]` with the row's values in column order as bulk strings in their [parameter encoding](../../protocol/parameters.md#parameters), null for NULL, or null for a deleted block, and `chunk_row` the chunk columns the same way, or null when unchanged.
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
After [PROMOTE TABLE](../tables/manual-promotion.md#manual-promotion), pushes for the old epoch receive NO_TABLE when no other table of that epoch exists. Re-establish replication from the new primary's epoch.
MIGRATE also refuses ALTER TABLE and CREATE SLOT steps on a follower.
Reads, WATCH, DROP TABLE, RENAME TO and ALTER TABLE SET of options work.
A data directory holds one table per epoch, so a follower and its primary are on different servers.
A second table of an epoch is refused with `INVALID_ARGUMENT reason=epoch_in_use` even while the existing table is fenced.

| Error | When |
| --- | --- |
| DISK_FULL | The push would advance the follower while the server's free-space floor or the follower's file byte limit refuses writes. |
| INTERNAL | The follower is fenced. Run RECOVER TABLE or restart the writer before resending the push. |
| INVALID_ARGUMENT | `txn_tables` is present and is neither null nor a list naming only the follower selected by `epoch`. |
| INVALID_ARGUMENT | The push is malformed, NULL, or of a kind APPLY does not take, such as `resync` or `schema`. |
| INVALID_ARGUMENT `reason=apply` | A chunk's version is not the push's revision, a form does not carry its revision and commit time, a row has the wrong number of values, or a block lies in another chunk. |
| INVALID_ARGUMENT `reason=not_follower` | The table of that epoch is not a follower. |
| NO_TABLE | No table has the push's epoch. |
| PERMISSION_DENIED | You lack REPLICATION. |
| SCHEMA_MISMATCH | The push or a form has another schema version than the follower. |

A refused push changes nothing.
Retry a commit after a confirmed rollback using the same push.
After OUTCOME_UNKNOWN, recover the table or restart before retrying.

## APPLY GROUP availability

`APPLY GROUP $1 $2 ...` requires REPLICATION and returns `INVALID_ARGUMENT reason=invalid_argument` until commit group replication is available. A replication push with a transaction id also receives INVALID_ARGUMENT through `APPLY $1`.

Use [APPLY CATALOG](apply-catalog.md) for follower table topology.

[Feed reference index](../FEED.md)
