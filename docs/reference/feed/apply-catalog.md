# APPLY CATALOG

`APPLY CATALOG $1` takes the RESP3 bytes of one [WATCH CATALOG](watch-catalog.md#watch-catalog) `catalog` or `progress` push, up to `--feed-buffer-bytes` and 1048576 values. It needs REPLICATION and an exclusive writer with the `catalog_revision` and `catalog_apply` directory features. Run it outside transactions.
An existing directory can add a missing feature with [ENABLE FEATURE](../tables/feature-activation.md#feature-activation). Restart after enabling `catalog_revision` to start its durable WATCH CATALOG clock.

Send a `snapshot` to initialize a receiver or start a different catalog epoch. Send later deltas and progress in stream order. Gaps between revisions are allowed, and every catalog push requires the string marker. On `resync`, wait for the complete snapshot that follows. APPLY CATALOG refuses an `incomplete` inventory from an earlier sender.

- A table create makes an empty follower with the primary's epoch, block and chunk columns, geometry, checks and table options. An unfollowed epoch in an `alter` can also create a follower. Creation requires schema version 1, the `feed_slots` feature, and options that agree with the receiver's explicit flags. A missing follower whose entry has a later schema version requires a seed that carries schema history.
- A table drop removes a follower of that name. A drop and create of the same epoch move the existing follower, as does a swap expressed by the two table alters. The epoch and data move together.
- A complete snapshot reconciles the follower names and drops followers whose epochs are absent. Use one primary per follower directory. A local writable table at a desired name is a conflict. Catalog replay ignores the reserved legacy table name `catalog`.
- Before changing names or saving the cursor, replay checks that a follower of a matching epoch has the same chunk geometry and, at the same schema version, the same column and check descriptors. It also checks filesystem destinations that the replay plan does not vacate.
- An alter at the same name and epoch leaves the follower's schema and options in place. User, grant, slot and index changes leave local state in place. Replay keeps grants attached to their local names.

The response is the saved `{epoch, revision}`. A push at or below the saved revision in the same epoch returns the saved position. Use `SHOW APPLIED CATALOG` with REPLICATION to retrieve it after reconnecting to the exclusive writer. That query returns null before the first successful apply and on read-only and shared servers. SHOW STATUS also includes it under `applied_catalog`. Use the position in `WATCH CATALOG AFTER epoch revision` on the primary. If APPLY CATALOG fails, stop forwarding later pushes and resume from the stored position. Changes before the failure may already be visible and replay keeps matching epochs.

Catalog replay sets up tables for an independent table replication stream. Table APPLY currently accepts single-table commit and progress pushes. Table `schema`, `collect`, and `compact` pushes receive INVALID_ARGUMENT.

[Feed reference index](../FEED.md)
