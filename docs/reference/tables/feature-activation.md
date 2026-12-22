# Feature activation

`SHOW STATUS` requires MONITOR or ADMIN on `*` and reports recorded directory and table features, plus the roles and epochs of tables it can inspect.
`tables` lists the tables whose features can be read; a table's `state` is `ok`, `fenced` with the fence reason, or `frozen`.
A `frozen` table is fenced and has a slot that is not lost: its store failed closed after a durability failure, so its slots' durable `revision` stays until RECOVER TABLE or a restart; its `reason` says so and names the fence reason.
`fenced` lists, with the fence reason, the fenced tables whose features cannot be read: those whose store is not open or whose feed cleanup failed.
Its protected snapshot refuses unhealthy serving state instead of guessing whether activation completed.
`ENABLE FEATURE 'name'` requires ADMIN on `*` and returns OK when a feature supported for online activation is already enabled.

New directories enable `feed_slots`, `migrations`, `table_lineage`, `slot_filters`, `feature_activation`, `chunk_model`, `commit_groups`, `catalog_revision`, `messages`, `slot_partitions`, `write_tags`, and `catalog_apply`.
`commit_groups` installs the INACTIVE [commit owner](../../storage-format/commit-group-owner.md#commit-group-owner). [Transactions](../transactions/transaction-statements.md) can commit across tables through a synced directory decision.
COMMIT makes its writes [durable in every table mode](../../durability/write-acknowledgements.md).
`catalog_revision` keeps the [catalog revision](../feed/watch-catalog.md#watch-catalog) across restarts from the next start after it is enabled.
A directory keeps its recorded bits. Enable `feature_activation` first to add other bits through online activation.
Starting a writer with WAL archiving also enables the directory's `wal_archive` bit.
`secondary_indexes` activation records a directory bit even before a table has an index. A table carries the bit while it has one or more indexes.
`quorum_failover` is activated by [explicit replication bootstrap at startup](../server/replication-group.md#bootstrap-a-group). A writable single-process catalog returns `startup_required` for this name before checking the directory's activation prerequisite or any table fence.
New single-process `fsync-wal` primary tables use shared durability by default when WAL archiving is off. Start the server with `--no-shared-durability-log` to create native WAL tables. The creation flag leaves existing table features in place.
`ENABLE FEATURE 'shared_durability_log'` marks existing `fsync-wal` primary tables. It is a no-op when all eligible tables already have the bit or there are no eligible tables. SHOW STATUS reports the bit in each marked table's `enabled` list. A marked table can use either synced mode. ALTER TABLE and MIGRATE reject a switch to `relaxed`. If a stored manifest already has that combination, startup fences the table and reports it in SHOW STATUS.
Activation needs the exclusive writer lock and takes the exclusive serving lease while publishing, so close independent read-only servers first. With WAL archiving configured, the command returns `feature_unavailable` before checking the directory's activation prerequisite or table fences. Follower tables retain native WAL durability for APPLY. [Shared durability log](../../storage-format/shared-durability-log.md)
Activation first runs a WAL barrier on each table it marks. The first barrier after a server start syncs every file of the table, so a large table can pause for that sync. It prepares every eligible log before recording its decision. After a failure with no published decision, the tables keep their current feature bits and the activation discards empty preparations. A writer opening an unmarked table removes any such preparations left by an interruption once the catalog has handled any durable decision. Recovery syncs a pending journal and its parent before publishing table manifests.
For a managed replication seed, the stopped-directory genesis tool can convert these tables to native WAL. [Bootstrap a group](../server/replication-group.md#bootstrap-a-group)
Newly prepared shared logs on tables without `max_disk_bytes` reserve `--shared-durability-segment-bytes` per segment, 16 MiB by default. Rotation can temporarily hold both segments and can retry with a header-only successor if it runs out of space or filesystem quota preparing that reservation. Tables with a table quota prepare header-only segments. Writer reopen releases unused padding if the table now has a quota. Disk usage includes reserved bytes while they exist. [Shared durability log](../../storage-format/shared-durability-log.md)
Activation validates every table before recording its durable decision, then updates only that feature's registered owners.
A fenced table refuses activation with its fenced message until RECOVER TABLE.
An incomplete published activation fences serving until writer startup completes recovery.

| Error | Meaning |
|---|---|
| INVALID_ARGUMENT reason=feature_disabled | The command needs explicit activation of the named feature. |
| INVALID_ARGUMENT reason=feature_required | Enable the prerequisite named by `feature` first. |
| INVALID_ARGUMENT reason=unknown_feature | The feature name is not registered. |
| INVALID_ARGUMENT reason=startup_required | The named feature requires explicit replication bootstrap at startup. |
| INVALID_ARGUMENT reason=feature_unavailable | The current server configuration prevents activation of the named feature. |
| OUTCOME_UNKNOWN stage=barrier_sync | Syncing a table before activation failed. The feature is not activated, and the table named by SHOW STATUS is fenced until RECOVER TABLE. |
| OUTCOME_UNKNOWN stage=feature_activation | Publication may have happened; restart to finish recovery. |

[Table reference index](../TABLES.md)
