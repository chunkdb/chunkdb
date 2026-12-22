# APPLY

`APPLY $1` writes one replication push into the follower table whose epoch the push names, keeping the supplied epoch, revision, chunk versions and commit time.
The WAL frames and live WATCH event carry the user supplied in the push.
APPLY needs REPLICATION and is refused inside a transaction and on a `--read-only` server.
The application supplies `$1` as the RESP3 bytes of a `replication`, `schema`, `collect`, `compact` or `progress` push, up to `--feed-buffer-bytes` and 1048576 values. An application can obtain these pushes from [WATCH REPLICATION](watch-replication.md#watch-replication). APPLY rejects `resync` pushes. The application must stop at a gap before applying later pushes.
A `replication` push is `[replication, epoch, revision, commit_time_ms, user, schema_version, chunks, tag, txn, txn_tables]`. `tag` is the source commit's [write tag](../../protocol/write-tags.md) or null, and the follower keeps it.
With a null `txn`, `txn_tables` must be null or an array containing only the name of the follower selected by `epoch`.
With a `txn`, `txn_tables` holds the transaction's `[table, epoch]` pairs, including the push's own epoch. APPLY takes such a push only when it is the whole transaction. A transaction over several tables goes through [APPLY GROUP](#apply-group).
Each chunk is `[cx, cy(, cz), version, kind, data]` with `version` equal to `revision`.
Kind `form` carries the chunk's form after the commit, or null when the commit left it empty; kind `rows` carries `[blocks, chunk_row]`, each block `[x, y(, z), row]` with the row's values in column order as bulk strings in their [parameter encoding](../../protocol/parameters.md#parameters), null for NULL, or null for a deleted block, and `chunk_row` the chunk columns the same way, or null when unchanged.
A `progress` push, `[progress, epoch, revision]`, raises the follower's revision.
The reply is `applied` or `skipped`. A push at or below the follower's applied position is skipped after admission to the follower.
On a fenced follower, including one with a failed snapshot generation publication, APPLY returns INTERNAL until recovery, even for pushes at revisions already visible in memory.
Every chunk of a push commits at its revision, whole or not at all, and is durable when APPLY answers, in every durability mode.
After a restart the follower's revision is its last applied commit; progress applied since is not kept.
A commit applies whatever the follower's `--txn-max-written-chunks`; the follower's `var_max_chunk_bytes` must be at least the primary's.
A follower's checkpoints do not collect its empty chunks until the source's `collect` push arrives.

### Schema, collection and compaction

HELLO advertises `replication_apply_maintenance`. Send these pushes with APPLY in stream order. Each moves the follower to its revision and answers `applied` or `skipped`.

- `schema` adds the next schema version to the follower, also when it holds data. Its block and chunk schema histories must continue the follower's. The version and the push's revision are durable together. A version the follower already has only moves its revision. A skipped version returns SCHEMA_MISMATCH. If the source dropped or retyped its expiry column, the follower's `expire_column` option is cleared. A local index on a dropped or retyped column refuses the push until you drop the index.
- `collect` retires an empty chunk behind its tombstone. The chunk must hold the deletion at the version and commit time in the push. It waits while a backup links the follower's files. Sent again after a restart, it is also accepted when a later `compact` already dropped the tombstone.
- `compact` drops deletion identities below `before`, as COMPACT TOMBSTONES did on the source.

Schema and compaction pushes wait for the follower's statements and backups and reopen the table, as ALTER TABLE does. Its watches continue and receive the same pushes at the same revisions. After a restart the position can return to the last commit or schema version. Applying the later pushes again is safe.

### Create a follower

A follower is made with `CREATE TABLE f (...) WITH follower = 'epoch'`, the primary table's epoch, for a primary table without commits or schema changes.
It requires the `feed_slots` table feature for WAL user metadata.
It refuses SET BLOCK, DELETE BLOCK, SET CHUNK, SET CHUNKS, area writes, ALTER TABLE column and check changes, COMPACT TOMBSTONES and CREATE SLOT with `INVALID_ARGUMENT reason=follower`.
After [PROMOTE TABLE](../tables/manual-promotion.md#manual-promotion), pushes for the old epoch receive NO_TABLE when no other table of that epoch exists. Re-establish replication from the new primary's epoch.
MIGRATE also refuses ALTER TABLE and CREATE SLOT steps on a follower.
Reads, WATCH, DROP TABLE, RENAME TO and ALTER TABLE SET of options work.
A data directory holds one table per epoch, so a follower and its primary are on different servers.
A second table of an epoch is refused with `INVALID_ARGUMENT reason=epoch_in_use` even while the existing table is fenced.

| Error | When |
| --- | --- |
| DISK_FULL | The push would advance the follower while the server's free-space floor or the follower's file byte limit refuses writes. |
| INTERNAL | The follower is fenced. Run RECOVER TABLE or restart the writer before resending the push. |
| INVALID_ARGUMENT | `txn` is null and `txn_tables` is neither null nor a list naming only the follower selected by `epoch`. |
| INVALID_ARGUMENT | The push is malformed, NULL, or of a kind APPLY does not take, such as `resync`, or a schema push does not continue the follower's history, or a collected chunk is not the follower's deletion at that version. |
| INVALID_ARGUMENT `reason=archive_enabled` | APPLY GROUP writes several followers of a server with WAL archiving on. |
| INVALID_ARGUMENT `reason=feature_disabled feature=commit_groups` | The push carries a `txn` and the follower's directory lacks `commit_groups`. |
| INVALID_ARGUMENT `reason=feature_disabled feature=write_tags` | The push carries a `tag` and the follower's directory lacks `write_tags`. |
| INVALID_ARGUMENT `reason=group_required` | APPLY received one part of a transaction that changed several tables. |
| INVALID_ARGUMENT `reason=group_incomplete` | APPLY GROUP lacks the push of a declared table that this directory holds. |
| INVALID_ARGUMENT `reason=group_position` | One follower of the transaction already passed its revision and another did not. |
| INVALID_ARGUMENT `reason=apply` | A schema push names a version the follower has with another history, a chunk's version is not the push's revision, a form does not carry its revision and commit time, a row has the wrong number of values, or a block lies in another chunk. |
| INVALID_ARGUMENT `reason=not_follower` | The table of that epoch is not a follower. |
| NO_TABLE | No table has the push's epoch. |
| PERMISSION_DENIED | You lack REPLICATION. |
| SCHEMA_MISMATCH | The push or a form has another schema version than the follower. |

A validation failure leaves the follower unchanged. Retry a confirmed rollback with the same push. After OUTCOME_UNKNOWN or a fence, recover the table or restart the writer and check its position before retrying.

## APPLY GROUP

`APPLY GROUP $1 [$2 ...]` applies all the chunks of one source commit to one follower, or to every follower a cross-table transaction changed. It requires REPLICATION on `*` and runs outside transactions on a writable server. HELLO advertises `replication_apply_group`, and `replication_apply_tables` for several followers.

`WATCH t REPLICATION` sends one `replication` push per commit, including transactions that read several tables and write several chunks of `t`. Pass that push unchanged as the binary parameter of `APPLY GROUP $1`. Use `APPLY $1` for progress, schema, collection and compaction.

A transaction that changed several tables sends one push per table with the same `txn` and `txn_tables`. Collect the push of each listed epoch from the tables' streams and send them in one statement, such as `APPLY GROUP $1 $2`, in any order. The followers are found by epoch, so their local names can differ. All of them take their source revisions together or none does, also after a crash. The commit is durable in every mode. It needs `commit_groups` and WAL archiving off. Follower pushes keep the source's `txn` and `txn_tables`, while SHOW STATUS counts the follower directory's own group decisions.

The receiver checks the pushes against `txn_tables`. A declared table that this directory holds and the statement leaves out is refused with `reason=group_incomplete`. Leave a push out only for a table that you do not mirror or that the source dropped before you received it, and apply the [catalog](#apply-catalog) drop first. A push whose epoch no table has returns NO_TABLE, which means the catalog stream is behind.

If you supply the chunks of a table in several frames, send them together in one statement. Each parameter holds a complete [replication push](#apply) with a nonempty subset of the chunks. Number the parameters consecutively from `$1` in order. Include every chunk exactly once. The statement defines the complete set of chunks, so the receiver cannot detect a chunk omitted by the caller. Sending parts as separate statements can advance the revision after the first part and skip the rest.

All frames of one table must agree on positive revision, commit time and schema version, and all frames on user, `tag`, `txn` and `txn_tables`. Every chunk version must equal its table's revision. Repeated coordinates, mixed commits and progress receive INVALID_ARGUMENT. The entire statement shares the `--feed-buffer-bytes` and 1048576-value limits.

The reply is `applied` once all chunks are durable, or `skipped` if every follower has already reached its revision. A successful new commit emits one replication push per follower. Follow the [APPLY retry rules](#apply) with the whole group. After OUTCOME_UNKNOWN from a group over several followers, restart the writer, since RECOVER TABLE cannot settle a directory decision.

## APPLY CATALOG

`APPLY CATALOG $1` takes the RESP3 bytes of one [WATCH CATALOG](watch-catalog.md#watch-catalog) `catalog` or `progress` push, up to `--feed-buffer-bytes` and 1048576 values. The value limit also applies to bootstrap and resync snapshots. Increasing the byte limit does not make a snapshot above the value limit applicable. APPLY CATALOG needs REPLICATION and a writable server with the `catalog_revision` and `catalog_apply` directory features. Run it outside transactions.
An existing directory can add a missing feature with [ENABLE FEATURE](../tables/feature-activation.md). Restart after enabling `catalog_revision` to start its durable WATCH CATALOG clock.

Send a `snapshot` to initialize a receiver or start a different catalog epoch. Send later deltas and progress in stream order. Gaps between revisions are allowed, and every catalog push requires the string marker. On `resync`, send the complete snapshot that follows. If it is marked `incomplete`, watch again for a complete snapshot.

- A table create makes an empty follower with the primary's epoch, block and chunk columns, geometry, checks and table options. An unfollowed epoch in an `alter` can also create a follower. Creation requires the `feed_slots` feature and options that agree with the receiver's explicit flags. For schema versions above 1, creation uses the two binary schema areas in the descriptor to preserve the primary's schema history. A descriptor missing that history receives INVALID_ARGUMENT with reason `catalog_seed_required`.
- A table drop removes a follower of that name. A drop and create of the same epoch move the existing follower, as does a swap expressed by the two table alters. The epoch and data move together.
- A complete snapshot reconciles the follower names and drops followers whose epochs are absent. Use one primary per follower directory. A local writable table at a desired name is a conflict. Catalog replay ignores the reserved table name `catalog`.
- Before changing names or saving the position, replay checks immutable geometry and, at the same schema version, column and CHECK descriptors for each matching epoch. It also checks filesystem destinations that the replay plan does not vacate.
- An alter at the same name and epoch leaves the follower's schema and options in place. User, grant, slot and index changes leave local state in place. Replay keeps grants attached to their local names.

The response is the saved `{epoch, revision}`. A push at or below the saved revision in the same epoch returns the saved position. Use `SHOW APPLIED CATALOG` with REPLICATION to retrieve it after reconnecting. That query returns null before the first successful apply and on read-only servers. SHOW STATUS also includes it under `applied_catalog`. Use the position in `WATCH CATALOG AFTER epoch revision` on the primary. If APPLY CATALOG fails, stop forwarding later pushes and resume from the stored position. Changes before the failure may already be visible and replay keeps matching epochs.

| APPLY CATALOG error | When |
| --- | --- |
| INVALID_ARGUMENT `reason=catalog_conflict` | A desired name holds a local writable table or another follower epoch, or the geometry, columns or checks of a matching epoch differ. |
| INVALID_ARGUMENT `reason=catalog_seed_required` | A table above schema version 1 comes without its schema history. |
| INVALID_ARGUMENT `reason=catalog_snapshot_required` | The push is marked `incomplete`, or a delta or progress arrives before a snapshot of its epoch was applied. |
| INVALID_ARGUMENT `reason=feature_disabled` | The directory lacks the feature named in `feature`: `catalog_revision`, `catalog_apply` or `feed_slots`. |
| TABLE_EXISTS | A path the plan needs under the data directory is occupied. |

Catalog replay sets up tables for an independent table replication stream, which owns commits, schema changes, collection and compaction. A follower created at a later schema version accepts commits from that version on. Before you apply a drop, apply what you hold from the dropped table's stream. A rename ends the table's watches: watch the new name, confirm that no commit was missed, and send a `progress` push with the new watch's starting position.

[Feed reference index](../FEED.md)
