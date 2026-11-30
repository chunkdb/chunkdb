# WATCH REPLICATION and APPLY protocol

The `replication_apply` HELLO feature permits follower tables and [APPLY](../reference/feed/apply.md#apply). [APPLY CATALOG](../reference/feed/apply-catalog.md) requires the `catalog_revision` and `catalog_apply` directory features. `APPLY GROUP $1 $2 ...` remains reserved. Admission checks REPLICATION before returning `INVALID_ARGUMENT reason=invalid_argument` while commit group replication is unavailable.

The `replication_watch` feature permits WATCH table REPLICATION and its single-table replication stream.

- `[replication, epoch, revision, commit_time_ms, user, schema_version, chunks, tag, txn, txn_tables]`, from WATCH table REPLICATION, with null `tag`, `txn` and `txn_tables`. Each chunk is `[cx, cy(, cz), version, kind, data]`. `kind` is `form` for a complete chunk form or null, or `rows` for `[blocks, chunk_row]`. Row values are bulk strings in parameter encoding or null.
- Replication watches extend `schema` with `checks` and `step` and receive `[collect, epoch, revision, chunks]` and `[compact, epoch, revision, before]`. See [WATCH REPLICATION](../reference/feed/watch-replication.md#watch-replication) for their fields and resume rules.
