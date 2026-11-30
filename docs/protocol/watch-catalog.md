# WATCH CATALOG protocol

The `watch_catalog` feature permits WATCH CATALOG and its `catalog` events.

- `[catalog, epoch, revision, commit_time_ms, user, events, txn, marker]`, from WATCH CATALOG [AFTER epoch revision], with an event map of `kind`, `action`, `name`, `table` and `data` for each visible change. The bulk string marker is `snapshot` for a complete inventory or `delta` for changes. Initial and replacement inventories wait until the visible catalog is complete.

When no catalog change is pending for a watch, `progress` can advance it past one or more invisible revisions, as described in [WATCH CATALOG](../reference/feed/watch-catalog.md#watch-catalog).
