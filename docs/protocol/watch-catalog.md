# WATCH CATALOG protocol

The `watch_catalog` feature permits WATCH CATALOG and its `catalog` events.

- `[catalog, epoch, revision, commit_time_ms, user, events, txn, whole]`, from WATCH CATALOG [AFTER epoch revision], with an event map of `kind`, `action`, `name`, `table` and `data` for each visible change. `whole` is true when a snapshot includes every table identity. Changes and snapshots with unread table identities carry false.

When no catalog change is pending for a watch, `progress` can advance it past one or more invisible revisions, as described in [WATCH CATALOG](../reference/feed/watch-catalog.md#watch-catalog).
