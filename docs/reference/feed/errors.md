# Errors

| Error | When | What to do |
| --- | --- | --- |
| AUTH_REQUIRED reason=user_dropped | Your user was dropped while watching; sent best-effort, and the connection closes. | Log in again as an existing user. |
| BUSY | The watch limit is reached. A slot catch-up worker refusal includes `reason=slot_worker_limit` and `table`. | Close another watcher or retry later. |
| INTERNAL reason=watch_feed_failed | `the catalog feed failed; watch the catalog again`: the server could not read the catalog after a change. | Watch the catalog again to receive a fresh snapshot. |
| INTERNAL reason=watch_feed_failed | `watched table was swapped; watch it again` or `watched table was renamed; watch it again`. | Watch the table by its name after [SWAP TABLES or RENAME TO](../tables/table-names.md), from your saved position. |
| INTERNAL reason=watch_feed_failed | `watched table was promoted; watch it again`. | Start a watch of the new epoch after [PROMOTE TABLE](../tables/manual-promotion.md#manual-promotion). |
| INTERNAL reason=watch_feed_failed | `watched table is fenced; watch it again after RECOVER TABLE` or `watched table was recovered; watch it again to resume`. | Watch it again after [RECOVER TABLE](../tables/recovery.md), from your saved position. |
| INVALID_ARGUMENT | A slot already exists without IF NOT EXISTS, or is absent for WATCH SLOT or DROP SLOT without IF EXISTS. | Check SHOW SLOTS. |
| INVALID_ARGUMENT | ACK decreases the accepted position or exceeds the last eligible position fully sent, or ACK or UNWATCH is sent outside a watch. | Acknowledge only processed events on a slot watch. |
| INVALID_ARGUMENT | CREATE SLOT or DROP SLOT names a table with a different epoch from IF EPOCH. | Verify the intended table and its epoch before trying again. |
| INVALID_ARGUMENT | WATCH AREA without an open watch, on a slot watch (`reason=slot_filters`), on a catalog or replication watch, or with axes other than the table's. An open watch keeps its areas. | Use an ordinary table watch without SLOT and give the table's axes. |
| INVALID_ARGUMENT | WATCH names a partition the slot does not have, or MIGRATE gives PARTITIONS. | Name partitions below the slot's count; create a partitioned slot outside MIGRATE. |
| INVALID_ARGUMENT | MEMBER names a slot with one partition, or a registered member joins with another ACK TIMEOUT. | Create the slot with PARTITIONS of 2 or more, and rejoin with the same timeout. |
| INVALID_ARGUMENT | You run any form of WATCH, CREATE SLOT or DROP SLOT on a server started with `--read-only`. A member of a replication group without synchronous writes refuses them with `reason=replication_fenced` or a [leadership reason](../../protocol/errors.md). | Run it on a writable server. |
| INVALID_ARGUMENT | CREATE SLOT names a slot that begins with `chunkdb_`. These names are reserved for the server. | Use another name. |
| INVALID_ARGUMENT reason=not_leader | WATCH with SLOT, CREATE SLOT or DROP SLOT runs on a member of a replication group that is not its leader. An open slot watch ends with this reply when the leadership moves, and the connection closes. `leader_id` and `leader_endpoint` name the new leader, or are empty while it is unknown. | Run it on the leader. [The slot continues there](slot-delivery.md#in-a-replication-group) after its saved position. |
| INVALID_ARGUMENT reason=stale_term, no_quorum | The same statements in a [replication group](../../protocol/replication-group.md#synchronous-writes) whose leadership changed since your login, or which has no majority now. They changed nothing. | Log in again, or retry after a pause. |
| INVALID_ARGUMENT | WATCH, CREATE SLOT, DROP SLOT or SHOW SLOTS runs inside a transaction. | Run it outside the transaction. |
| INVALID_ARGUMENT reason=feature_disabled | CREATE SLOT needs the table feature named in `feature`: `feed_slots`, `slot_filters` or `slot_partitions`. | [Enable the feature](../tables/feature-activation.md#feature-activation). |
| INVALID_ARGUMENT reason=follower | CREATE SLOT names a follower table. | Create the slot on the primary. |
| INVALID_ARGUMENT reason=slot_filters | WATCH or conditional creation uses different slot filters, or conditional creation gives another OWNER or partition count. | Inherit its filters or create another slot. |
| INVALID_ARGUMENT reason=slot_generation | The ACK generation is missing or mismatches the member's watch, or an ACK for a manual watch includes a generation. | Use the generation supplied by the current member watch. |
| NO_TABLE | The table is absent, inaccessible or dropped. DROP TABLE ends an open watch without SLOT with `reason=watch_table_dropped`. Losing READ or the wildcard ADMIN needed for another user's slot ends the watch with best-effort `reason=watch_access_lost` and closes the connection. | Check the table and access. |
| OUT_OF_RANGE | A single slot change or schema event, as the slot's filters send it and with its ACK TIMEOUT record when set, is larger than the table's `feed_buffer_bytes`. | Increase feed_buffer_bytes before reconnecting. |
| OUT_OF_RANGE | The slot file has insufficient space to record the first authenticated watch's user name. | Free room in the table's slot records before attaching. |
| OUTCOME_UNKNOWN stage=replication_quorum | The leadership ended after CREATE SLOT, DROP SLOT or the first owner of a watched slot was staged. The next leader keeps or replaces the change. | Check SHOW SLOTS on the current leader, or repeat the statement with IF NOT EXISTS or IF EXISTS. |
| OUTCOME_UNKNOWN stage=slot_records | A slot record may or may not have been written. An open watch ends with `reason=slot_watch_failed`. | [Recover the table](../tables/recovery.md) or restart the writer, then check SHOW SLOTS. |
| PERMISSION_DENIED | A user with table access lacks ADMIN for slot creation or removal, or watching another user's slot or taking over another user's watch requires ADMIN on `*`. | Request access. |
| PERMISSION_DENIED | WATCH CATALOG lacks both MONITOR and ADMIN on `*`. Losing that access or losing MANAGES USERS on a catalog watch that shows users ends the watch with best-effort `reason=watch_access_lost` before the connection closes. | Check `right` and `table`, then request access. |
| PERMISSION_DENIED | `WATCH table REPLICATION` requires REPLICATION on `*`. Losing that right ends the watch with best-effort `reason=watch_access_lost`. | Request REPLICATION and reconnect. |
| PROTOCOL reason=watch_protocol | You send another statement while streaming, or ACK on a watch without SLOT. The connection closes. | Use a separate connection. |
| RATE_LIMITED reason=statements_per_sec | An ACK, UNWATCH or WATCH AREA exceeds the user's statement limit. It has no effect and the watch stays open. | Send it again after `retry_after_ms`. Acknowledge less often. |
| SLOT_BUSY | `reason=group_active` means a manual watch conflicts with a member group. `reason=member_busy` means the member name already has a watch or reservation. `reason=group_full` means no unreserved partition is available to a new member. | Release the conflicting watch or wait for its reservation to expire. |
| SLOT_BUSY | `reason=slot_attached` means a member join conflicts with a manual watch, a requested partition already has a watcher or several watches hold the requested partitions during TAKEOVER. `reason=takeover_pending` means a handoff is in progress. | Close the existing watcher, watch other partitions, or let the handoff finish. |
| SLOT_LOST | `retention_limit` means retained history is unavailable, and `schema_filter` means a projected column was dropped. `slot_dropped` means the slot was dropped. An open watch ends with `reason=slot_watch_failed` and reports the underlying loss in `slot_reason`. | Rebuild state and recreate the slot. |
| TIMEOUT reason=ack_timeout | At a clean frame boundary, the slot watch reports an expired ACK deadline before closing. | Resume from the last applied position. |

[Feed reference index](../FEED.md)
