# Feature activation

```text
ENABLE FEATURE (name | 'name')
```

ENABLE FEATURE turns on a storage feature that the data directory does not have yet. It requires ADMIN on `*` and returns `OK`, also when the feature is already enabled.
It needs a server started without `--read-only`. A feature cannot be turned off again.
[SHOW STATUS](show-status.md) lists the features of the directory and of each table.

## Features

New directories enable `feed_slots`, `migrations`, `table_lineage`, `slot_filters`, `feature_activation`, `chunk_model`, `commit_groups`, `catalog_revision`, `messages`, `slot_partitions`, `write_tags`, and `catalog_apply`.
A directory without `feature_activation` must enable it before any other feature.

These features start disabled:

| Feature | How it is enabled |
| --- | --- |
| `secondary_indexes` | ENABLE FEATURE, before the first [CREATE INDEX](secondary-indexes.md). A table lists it while it has an index. |
| `shared_durability_log` | By default on new `fsync-wal` tables. See [below](#shared-durability-log). |
| `wal_archive` | Starting a writer with WAL archiving. |
| `wal_archive_time` | ENABLE FEATURE, for [restores to a point in time](../../BACKUP.md). |
| `quorum_failover` | Only by [replication bootstrap at startup](../server/replication-group.md#bootstrap-a-group). |

`catalog_revision` keeps the [catalog revision](../feed/watch-catalog.md#watch-catalog) across restarts from the next start after it is enabled.
`commit_groups` lets one [transaction](../transactions/transaction-statements.md) write several tables.

## Shared durability log

New `fsync-wal` primary tables use a shared durability log when WAL archiving is off. Start the server with `--no-shared-durability-log` to create tables without it. The flag leaves existing tables as they are.

`ENABLE FEATURE 'shared_durability_log'` adds the log to existing `fsync-wal` primary tables. Close independent read-only servers first. A large table can pause while its files are synced. Follower tables keep their own WAL.

A table with the log can use `fsync-wal` or `fsync-checkpoint`. ALTER TABLE and MIGRATE refuse to set it to `relaxed`.

A table without `max_disk_bytes` reserves `--shared-durability-segment-bytes` per log segment, 16 MiB by default, and rotation can hold two segments for a while. Disk usage includes the reserved bytes. See [Shared durability log](../../storage-format/shared-durability-log.md).

## Failures

A fenced table refuses activation with INTERNAL until RECOVER TABLE.
After an activation that was published but not completed, the server refuses statements until a writer restart completes it.

The server checks the feature name first, then `startup_required`, `feature_unavailable`, `feature_required` and fenced tables, in that order.

| Error | Meaning |
|---|---|
| INVALID_ARGUMENT reason=feature_disabled | Another statement needs the feature named by `feature`. |
| INVALID_ARGUMENT reason=feature_required | Enable the feature named by `feature` first. |
| INVALID_ARGUMENT reason=unknown_feature | The server has no feature of that name. |
| INVALID_ARGUMENT reason=startup_required | `quorum_failover` is enabled only by replication bootstrap at startup. |
| INVALID_ARGUMENT reason=feature_unavailable | `shared_durability_log` cannot be enabled while WAL archiving is on. |
| OUTCOME_UNKNOWN stage=barrier_sync | Syncing a table before activation failed. The feature is not enabled, and that table is fenced until RECOVER TABLE. |
| OUTCOME_UNKNOWN stage=feature_activation | The activation may have been published. Restart the server to finish it. |

[Table reference index](../TABLES.md)
