# WATCH REPLICATION and APPLY protocol

The `replication_apply` feature permits follower tables and [APPLY](../reference/feed/apply.md#apply).

The `replication_watch` feature permits WATCH table REPLICATION and its replication stream of one table.

- `[replication, epoch, revision, commit_time_ms, user, schema_version, chunks, tag, txn, txn_tables]`, from WATCH table REPLICATION. `tag` is the commit's [write tag](write-tags.md) or null. `txn` and `txn_tables` are null except for a cross-table transaction, whose ID and `[table, epoch]` pairs they carry as in [change pushes](watch-and-durable-slots.md). Each chunk is `[cx, cy(, cz), version, kind, data]`. `kind` is `form` for a complete chunk form or null, or `rows` for `[blocks, chunk_row]`. Row values are bulk strings in parameter encoding or null.
- Replication watches extend `schema` with `checks`, `step`, `block_schema` and `chunk_schema` and receive `[collect, epoch, revision, chunks]` and `[compact, epoch, revision, before]`. See [WATCH REPLICATION](../reference/feed/watch-replication.md#watch-replication) for their fields and resume rules.

[APPLY CATALOG](../reference/feed/apply.md#apply-catalog) requires REPLICATION and the `catalog_revision` and `catalog_apply` directory features. It takes one `catalog` or `progress` push from WATCH CATALOG as a bulk parameter frame and returns `{epoch, revision}`. SHOW APPLIED CATALOG returns the same position under REPLICATION. Its reply is null before the first successful apply and on read-only servers. SHOW STATUS includes the position as `applied_catalog`.

The `replication_apply_group` feature permits [APPLY GROUP](../reference/feed/apply.md#apply-group) with REPLICATION on `*`. Send one `replication` push or several pushes with disjoint chunks of the same commit as consecutive bulk parameters. The response is one simple string, `applied` or `skipped`. The parameters share the [byte limit](parameters.md#parameters) and a total of 1048576 RESP3 values, including aggregates.

The `replication_apply_tables` feature permits the pushes of one cross-table transaction in APPLY GROUP, one or more for each follower. The `replication_apply_maintenance` feature permits `schema`, `collect` and `compact` pushes in APPLY.
