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
| `range_parts` | ENABLE FEATURE in a replication group. The group can then keep [ranges of sharded tables](../../storage-format/ranges.md). No statement makes the first range yet. |
| `quorum_failover` | Only by the [creation of a replication group](../server/replication-group.md#create-a-group). |

`catalog_revision` keeps the [catalog revision](../feed/watch-catalog.md#watch-catalog) across restarts from the next start after it is enabled.
`commit_groups` lets one [transaction](../transactions/transaction-statements.md) write several tables.

## Shared durability log

New `fsync-wal` primary tables use a shared durability log. Start the server with `--no-shared-durability-log` to create tables without it. The flag leaves existing tables as they are.

`ENABLE FEATURE 'shared_durability_log'` adds the log to existing `fsync-wal` primary tables. Close independent read-only servers first. A large table can pause while its files are synced. Follower tables keep their own WAL.

A table with the log can use `fsync-wal` or `fsync-checkpoint`. ALTER TABLE and MIGRATE refuse to set it to `relaxed`.

A table without `max_disk_bytes` reserves `--shared-durability-segment-bytes` per log segment, 16 MiB by default, and rotation can hold two segments for a while. Disk usage includes the reserved bytes. See [Shared durability log](../../storage-format/shared-durability-log.md).

## In a replication group

In a [replication group](../server/replication-group.md#take-writes-with-a-quorum) run ENABLE FEATURE on the leader. Every member then gets the feature, also one that is away or joins later.

Upgrade every member first. Each voter must have been connected to the leader since the last election and know the feature. A learner that is away does not matter. The error names the members that stand in the way.

A feature that tables have too closes all tables on each member until its files are written. Running statements finish first. `migrations`, `secondary_indexes`, `catalog_apply` and `range_parts` close no table.

A feature that closes the tables is refused with `reason=index_build_in_progress` while the leader builds an index.

A group cannot use `shared_durability_log`, `wal_archive` and `wal_archive_time`.

## Failures

A fenced table refuses activation with INTERNAL until RECOVER TABLE.
After an activation that was published but not completed, the server refuses statements until a writer restart completes it.

The server checks the feature name first, then `startup_required`, `feature_required` and fenced tables, in that order.

| Error | Meaning |
|---|---|
| INVALID_ARGUMENT reason=feature_disabled | Another statement needs the feature named by `feature`. |
| INVALID_ARGUMENT reason=feature_required | Enable the feature named by `feature` first. |
| INVALID_ARGUMENT reason=unknown_feature | The server has no feature of that name. |
| INVALID_ARGUMENT reason=feature_unavailable | A replication group cannot use the feature named by `feature`, or only a group can. |
| INVALID_ARGUMENT reason=member_feature | The members in the text have not said that they know the feature. Start or upgrade them. |
| INVALID_ARGUMENT reason=startup_required | `quorum_failover` is enabled only by a start that creates or joins a replication group. |
| OUTCOME_UNKNOWN stage=barrier_sync | Syncing a table before activation failed. The feature is not enabled, and that table is fenced until RECOVER TABLE. |
| OUTCOME_UNKNOWN stage=feature_activation | The activation may have been published. Restart the server to finish it. |

On a group the statement also gets the [replies of a leader and of other members](../../protocol/replication-group.md#synchronous-writes).

[Table reference index](../TABLES.md)
