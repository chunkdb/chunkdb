# Errors and URIs

An error reply is one line: a code, `key=value` fields and optional text for people.

```text
-ERR SCHEMA_MISMATCH current=2 actual=1 table=world reason=schema_mismatch the chunk was encoded for schema version 1; use DESCRIBE world and encode the chunk again with the current columns
```

Values percent-encode bytes 0x00–0x20, 0x7f–0xff, `%` and `=`. Every error includes `reason`, which defaults to the lowercase error code. Classify errors by code and fields, ignore the text, and preserve unknown keys.

## Codes

| Code | Meaning | Specific `reason` values and fields |
| --- | --- | --- |
| AUTH_FAILED | A login or peer admission failed. | `channel_binding`, `stale_login`, `no_group_users`, `auth_failure_limit`, `peer_mismatch`, `peer_required`, `cluster_required`, `member_removed` |
| AUTH_REQUIRED | The connection has no valid login. | `channel_binding`, `user_dropped`, `auth_failure_limit` |
| BUSY | A shared resource is full or in use. | `reply_budget`, `closing_reply_budget`, `input_budget`, `request_line_budget`, `handshake_limit`, `index_build_capacity`, `index_changed`, `index_resource`, `large_chunk_cache_full`, `peer_introductions`, `range_frozen` with `range`, `read_wait_budget`, `replication_install`, `slot_worker_limit` with `table`, `user_admission_memory` |
| CANCELLED | The statement was stopped before it applied. | `connection_killed`; always `applied=false` |
| CHECK_FAILED | A CHECK constraint is false. Nothing changed. | `check` names the constraint. |
| CONDITION_FAILED | The IF condition refused a block write. | `current` is the chunk version. |
| CONFLICT | The transaction ended without writing. | `chunk_changed`, `duration`, `history_limit`, `range_frozen`, `range_moved`, `snapshot_busy`, `table_changed` |
| DISK_FULL | There is no room for the write. | `min_free_disk`, `max_disk_bytes`, `disk_full`; see [Disk-full replies](disk-full.md) |
| INTERNAL | The server could not run the statement. The server log has the cause. | `index_ddl_committed`, `index_recovery_required`, `peer_secret`, `slot_watch_failed`, `transaction_recovery`, `watch_feed_failed` |
| INVALID_ARGUMENT | The statement cannot run as sent, or the server's configuration rules it out. | See [INVALID_ARGUMENT reasons](#invalid_argument-reasons). |
| KILLED | Another connection took over the slot. | `slot_takeover` |
| MIGRATION_MISMATCH | The migration name is recorded with other text. | |
| NO_TABLE | The table does not exist, or you have no right on it. | `watch_access_lost`, `watch_table_dropped` |
| OUTCOME_UNKNOWN | The change may or may not be applied. | `stage`, and `table` when one table is affected; see [Unknown outcomes](#unknown-outcomes) |
| OUT_OF_RANGE | A value or reply exceeds a bound. | `area_entry_too_large`, `response_limit`, `returning_limit` with `bound` and `limit` |
| PERMISSION_DENIED | You lack a right. | `watch_access_lost`; `right` and `table`, see [Rights](#rights) |
| PROTOCOL | The request breaks the protocol. | See [Connection-closing replies](connection-closing-replies.md). |
| RATE_LIMITED | A login or statement limit is reached. | `auth_ban`, `max_connections`, `statements_per_sec`; always `retry_after_ms` |
| RESYNC_REQUIRED | The history after SINCE is gone. | `history_lost` with `floor`, `epoch` and, when known, `current` |
| SCHEMA_MISMATCH | The form or push has another schema version. | `current`, `actual`, `table` |
| SLOT_BUSY | The slot, partition or member name is held. | `slot_attached`, `takeover_pending`, `group_active`, `group_full`, `member_busy` |
| SLOT_LOST | The slot's history is unavailable. | `retention_limit`, `schema_filter`, `slot_dropped`, `slot_watch_failed` |
| SYNTAX | The statement does not parse. | |
| TABLE_EXISTS | The table name is taken. | |
| TIMEOUT | A statement or slot ACK reached its deadline. | `ack_timeout`; `position_timeout` with `applied_index`; a statement timeout has `applied=false` |
| UNKNOWN_COMMAND | The server has no such statement. | |
| VERSION_MISMATCH | The IF VERSION or IF ABSENT condition refused the write. | `current`; [SET CHUNKS](area-writes.md) adds `chunk` and `if_version` or `if_absent` |

## Retry

| Codes | Action |
| --- | --- |
| BUSY, DISK_FULL, RATE_LIMITED | Wait for capacity or free space. Honor `retry_after_ms` when present. |
| CONDITION_FAILED, SCHEMA_MISMATCH, VERSION_MISMATCH | Read the rows, version or schema again before you retry. |
| CONFLICT | Run the whole transaction again. |
| OUTCOME_UNKNOWN | Inspect the state after recovery; never retry automatically. A request with an [ID](request-ids.md) can be repeated once the writer has recovered, or at once on the leader of a [replication group](replication-group.md#synchronous-writes). |
| INVALID_ARGUMENT with `not_leader`, `stale_term` or `no_quorum` | The write was not applied. [Find the leader or wait](replication-group.md#synchronous-writes), then send it again. |
| INVALID_ARGUMENT with `range_moved` | Send the statement to [the ranges in `next`](../reference/tables/range-statements.md#refusals). |
| INVALID_ARGUMENT with `range_not_here` | Read the map of the ranges again, wait a little and send the statement again. |
| TIMEOUT with `position_timeout` | [Ask another member](read-positions.md#require-a-position), or wait longer. |
| All other and unknown codes | Correct the request or resolve the reported condition. |

## INVALID_ARGUMENT reasons

| Area | `reason` values |
| --- | --- |
| [Login options](transport-and-greeting.md) | `option_value` and `duplicate_option`, with `option` |
| [Directory features](../reference/tables/feature-activation.md) | `feature_disabled`, `feature_required`, `feature_unavailable`, `member_feature`, `startup_required` and `unknown_feature`, with `feature` |
| [Transactions](transactions.md) and [request IDs](request-ids.md) | `transaction_recovery`, `id_reused`, `id_transcript`, `id_result_too_large` |
| [Indexes and lookups](secondary-indexes.md) | `index_exists`, `index_not_found`, `index_build_cancelled`, `index_candidate_limit`, `index_unavailable`, and `no_index` with `columns` |
| [Slots](watch-and-durable-slots.md) | `slot_filters`, `slot_generation` |
| [Followers and APPLY](../reference/feed/apply.md) | `follower`, `not_follower`, `epoch_in_use`, `apply`, `group_required`, `group_incomplete`, `group_position`, `catalog_conflict`, `catalog_seed_required`, `catalog_snapshot_required` |
| [Restore](../reference/server/backup-and-restore.md) and [backup stream](backup-stream.md) | `backup_invalid`, `split_transactions`, `backup_stream_pipeline` |
| [Replication group](replication-group.md) | `replication_fenced`, `replication_offset`, `peer_connection`, `duplicate_peer`, `peer_introductions`, `not_leader`, `stale_term`, `no_quorum`, `membership_pending`, `configuration_changed`, `unknown_member`, `invalid_membership`, `would_lose_quorum`, `leader_removal`, `transfer_failed`, `member_alive`, `no_replacement`, `ambiguous_replacement`, `learner_behind`, `member_feature`, `log_exhausted`, `entry_too_large`, `index_build_in_progress`, and `index_build_failed` with `member` |
| [Sharded tables](../reference/tables/range-statements.md#refusals) | `cross_range`, `range_not_here`, `range_required`, `range_busy`, `range_limit`, `table_id_required`, `other_table`, `unknown_map`, `other_map`, `sharded_table`, `not_sharded`, `table_dropped`, `owner_required`, `definition_required` and `other_definition` with `definition` and `key`, and `range_moved` with `range`, `next` and, after a split, `axis` and `at` |
| [Clusters](../reference/server/cluster.md#refusals) | `cluster_exists`, `no_cluster`, `map_exists`, `unknown_map`, `no_cluster_secret`, and `not_map_group` with `map_group` and `endpoints` |
| [Read positions](read-positions.md) | `position_group`, `position_version`, `position_unknown`, `position_invalid`, `position_in_transaction` |
| [Parameters](parameters.md) | `statement_parameter_limit` |

## Unknown outcomes

`stage` is one of `barrier_sync`, `feature_activation`, `index_manifest`, `migration_completion`, `publication_guard_reinstatement`, `replication_membership`, `replication_quorum`, `replication_transfer`, `slot_records`, `table_promotion`, `transaction_commit_sync`, `users_record`, `wal_append_repair` and `write_publication`.
The stage `replication_quorum` needs no recovery: [the group settles the write](replication-group.md#synchronous-writes). It adds `reason`, and its text asks you to read the data, or to repeat a write that has an ID.
The stage `replication_transfer` changes no data: [find the present leader](replication-group.md#leadership-transfer), and repeat the statement there if it is still needed.
For the other stages recover the table or restart the writer before you check the result. The reply's text says when RECOVER TABLE is not enough. Only a writer restart settles `feature_activation`, `migration_completion`, and a `transaction_commit_sync` of several tables or with an ID. See [Durability](../DURABILITY_CONTRACT.md) and [WAL barrier and repair errors](barrier-errors.md).

## Rights

In PERMISSION_DENIED, the decoded `right` names the required grant, such as `WRITE` or `MANAGES USERS`. Alternatives use ` or `. Combined requirements use ` and ` with parentheses for grouping.
`table` gives the table name, `*` for a wildcard grant, or an empty value when the check has no table scope. `MIGRATION ACCESS` refers to the rights for a recorded migration and has an empty `table` to keep its targets private.
RESTORE TABLE can report `right=MANAGES USERS or ADMIN on * or (BACKUP and ADMIN on table)` in decoded form, with the destination name in `table`. If you have BACKUP and lack ADMIN on the destination, the reply gives `right=ADMIN` and the destination name.

See also [client URIs](client-uris.md).
