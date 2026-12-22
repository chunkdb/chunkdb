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

## APPLY GROUP

`APPLY GROUP $1 [$2 ...]` applies all the chunks of one commit to one follower. It requires REPLICATION on `*` and runs outside transactions on a writable server. HELLO advertises `replication_apply_group`.

`WATCH t REPLICATION` sends one `replication` push per commit, including transactions that read several tables and write several chunks of `t`. Pass that push unchanged as the binary parameter of `APPLY GROUP $1`. Use `APPLY $1` for progress.

If you supply the chunks in several frames, send them together in one statement, such as `APPLY GROUP $1 $2`. Each parameter holds a complete [replication push](#apply) with a nonempty subset of the chunks. Number the parameters consecutively from `$1` in order. Include every chunk exactly once. The statement defines the complete set, so the receiver cannot detect a chunk omitted by the caller. Sending parts as separate statements can advance the revision after the first part and skip the rest.

All frames must agree on epoch, positive revision, commit time, user and schema version. Every chunk version must equal the revision. The single-table rules for `tag`, `txn` and `txn_tables` apply to every frame. Repeated coordinates, mixed commits, progress and cross-table transactions receive INVALID_ARGUMENT. The entire statement shares the `--feed-buffer-bytes` and 1048576-value limits.

The reply is `applied` once all chunks are durable, or `skipped` if the follower has already reached the revision. A successful new commit emits one replication push. Follow the [APPLY retry rules](#apply) with the whole group.

## APPLY CATALOG

`APPLY CATALOG $1` takes the RESP3 bytes of one [WATCH CATALOG](watch-catalog.md#watch-catalog) `catalog` or `progress` push, up to `--feed-buffer-bytes` and 1048576 values. The value limit also applies to bootstrap and resync snapshots. Increasing the byte limit does not make a snapshot above the value limit applicable. APPLY CATALOG needs REPLICATION and an exclusive writer with the `catalog_revision` and `catalog_apply` directory features. Run it outside transactions.
An existing directory can add a missing feature with [ENABLE FEATURE](../tables/feature-activation.md). Restart after enabling `catalog_revision` to start its durable WATCH CATALOG clock.

Send a `snapshot` to initialize a receiver or start a different catalog epoch. Send later deltas and progress in stream order. Gaps between revisions are allowed, and every catalog push requires the string marker. A boolean-only push is refused because it cannot distinguish a delta from an incomplete snapshot. On `resync`, send the complete snapshot that follows. If it is marked `incomplete`, watch again for a complete snapshot.

- A table create makes an empty follower with the primary's epoch, block and chunk columns, geometry, checks and table options. An unfollowed epoch in an `alter` can also create a follower. Creation requires the `feed_slots` feature and options that agree with the receiver's explicit flags. For schema versions above 1, creation uses the two binary schema areas in the descriptor to preserve the primary's schema history. A descriptor missing that history receives INVALID_ARGUMENT with reason `catalog_seed_required`.
- A table drop removes a follower of that name. A drop and create of the same epoch move the existing follower, as does a swap expressed by the two table alters. The epoch and data move together.
- A complete snapshot reconciles the follower names and drops followers whose epochs are absent. Use one primary per follower directory. A local writable table at a desired name is a conflict. Catalog replay ignores the reserved table name `catalog`.
- Before changing names or saving the position, replay checks immutable geometry and, at the same schema version, column and CHECK descriptors for each matching epoch. It also checks filesystem destinations that the replay plan does not vacate.
- An alter at the same name and epoch leaves the follower's schema and options in place. User, grant, slot and index changes leave local state in place. Replay keeps grants attached to their local names.

The response is the saved `{epoch, revision}`. A push at or below the saved revision in the same epoch returns the saved position. Use `SHOW APPLIED CATALOG` with REPLICATION to retrieve it after reconnecting to the exclusive writer. That query returns null before the first successful apply and on read-only and shared servers. SHOW STATUS also includes it under `applied_catalog`. Use the position in `WATCH CATALOG AFTER epoch revision` on the primary. If APPLY CATALOG fails, stop forwarding later pushes and resume from the stored position. Changes before the failure may already be visible and replay keeps matching epochs.

Catalog replay sets up tables for an independent table replication stream. Table APPLY accepts single-table commit and progress pushes. Table `schema`, `collect`, and `compact` pushes receive INVALID_ARGUMENT.

[Feed reference index](../FEED.md)
