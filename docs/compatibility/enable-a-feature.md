# Enable a feature

Use SHOW STATUS to inspect recorded directory and table masks, enabled names and protected activation state. For online activation, use `ENABLE FEATURE 'name'` with ADMIN on `*`. The server activates `quorum_failover` at the start that [creates or joins a replication group](../reference/server/replication-group.md#create-a-group). A directory needs `feature_activation` before enabling other features. Activation only adds bits.

Upgrade binaries that access the directory before enabling a bit they lack. In a replication group upgrade every member first. The leader refuses the statement while a [voter does not know the feature](../reference/tables/feature-activation.md#in-a-replication-group). To return to a binary that lacks the bit, restore a whole consistent backup from before activation with a tool that supports that backup's features. Removing records or manually clearing bits is unsafe. Restore requires `table_lineage` on backed-up tables.

The directory records the enabled features and each table manifest records its table features. Writer startup completes a surviving activation decision. Read-only startup refuses a pending decision. If publication is uncertain, the server returns OUTCOME_UNKNOWN and fences serving until recovery. A directory without a manifest that has undecided creation temporary files is refused and those files are kept. Use an empty directory for a fresh store.

See [Incompatibility bits and rollback backups](incompatibility-bits.md), [archiving](wal-archive.md), [secondary indexes](secondary-indexes.md) and [stored slots and migrations](slots-and-migrations.md).
