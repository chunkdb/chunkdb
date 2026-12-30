# WATCH CATALOG protocol

The `watch_catalog` feature permits WATCH CATALOG and its `catalog` events.

- `[catalog, epoch, revision, commit_time_ms, user, events, txn, whole, marker]`, from WATCH CATALOG [AFTER epoch revision], with an event map of `kind`, `action`, `name`, `table` and `data` for each visible change. The boolean `whole` is true when the appended bulk string `marker` is `snapshot`. The other markers are `delta` and `incomplete`. A snapshot certifies table names and epochs. Temporarily unreadable slots may be absent. For a table above schema version 1, `data` includes `block_schema` and `chunk_schema` bulk strings containing the published [manifest schema areas](../storage-format/schema-history.md) with their histories.

The `data` of a [sharded table](../reference/tables/range-statements.md) has `map`, the name of its map, `id`, the ID of the table, `definition` and `definition_key`, the number and the key of its definition in this group, and a null `epoch`. A group without a range of the table has the same record.

When no catalog change is pending for a watch, `progress` can advance it past one or more invisible revisions, as described in [WATCH CATALOG](../reference/feed/watch-catalog.md#watch-catalog).
