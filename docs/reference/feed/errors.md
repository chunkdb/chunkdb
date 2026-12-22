# Errors

| Error | When | What to do |
| --- | --- | --- |
| AUTH_REQUIRED reason=user_dropped | Your user was dropped while watching; sent best-effort, and the connection closes. | Log in again as an existing user. |
| BUSY | The watch limit is reached. A slot catch-up worker refusal includes `reason=slot_worker_limit` and `table`. | Close another watcher or retry later. |
| INTERNAL | `the catalog feed failed; watch the catalog again`: the server could not read the catalog after a change. | Watch the catalog again to receive a fresh snapshot. |
| INTERNAL | `watched table was swapped; watch it again` or `watched table was renamed; watch it again`. | Watch the table by its name after [SWAP TABLES or RENAME TO](../tables/table-names.md), from your saved position. |
| INTERNAL | The watched table was fenced or recovered. | Watch it again after [RECOVER TABLE](../tables/recovery.md), from your saved position. |
| INVALID_ARGUMENT | A slot already exists without IF NOT EXISTS, or is absent for WATCH SLOT or DROP SLOT without IF EXISTS. | Check SHOW SLOTS. |
| INVALID_ARGUMENT | ACK decreases the accepted position or exceeds the last eligible position fully sent, or ACK or UNWATCH is sent outside a watch. | Acknowledge only processed events on a slot watch. |
| INVALID_ARGUMENT | CREATE SLOT or DROP SLOT names a table with a different epoch from IF EPOCH. | Verify the intended table and its epoch before trying again. |
| INVALID_ARGUMENT | WATCH AREA without an open watch, on a slot watch (`reason=slot_filters`), on a catalog or replication watch, or with axes other than the table's. An open watch keeps its areas. | Use an ordinary table watch without SLOT and give the table's axes. |
| INVALID_ARGUMENT | WATCH names a partition the slot does not have, or MIGRATE gives PARTITIONS. | Name partitions below the slot's count; create a partitioned slot outside MIGRATE. |
| INVALID_ARGUMENT | You run WATCH CATALOG on a server that shares its data directory with other processes. | Watch the catalog on a server that is the only process of its data directory. |
| INVALID_ARGUMENT | You run WATCH, CREATE SLOT or DROP SLOT on a server started with `--read-only`. | Run it on a server started without `--read-only`. |
| INVALID_ARGUMENT reason=slot_filters | WATCH or conditional creation uses different slot filters, or conditional creation gives another OWNER or partition count. | Inherit its filters or create another slot. |
| INVALID_ARGUMENT reason=slot_generation | The ACK generation is missing or mismatches the member's watch, or an ACK for a manual watch includes a generation. | Use the generation supplied by the current member watch. |
| NO_TABLE | The table is absent, inaccessible or dropped. Losing READ or the wildcard ADMIN needed for another user's slot ends the watch with best-effort `reason=watch_access_lost` and closes the connection. | Check the table and access. |
| OUT_OF_RANGE | A single slot change or schema event, as the slot's filters send it and with its ACK TIMEOUT record when set, is larger than the table's `feed_buffer_bytes`. | Increase feed_buffer_bytes before reconnecting. |
| OUT_OF_RANGE | The slot file has insufficient space to record the first authenticated watch's user name. | Free room in the table's slot records before attaching. |
| PERMISSION_DENIED | A user with table access lacks ADMIN for slot creation or removal, or watching another user's slot or taking over another user's watch requires ADMIN on `*`. | Request access. |
| PERMISSION_DENIED | WATCH CATALOG lacks both MONITOR and ADMIN on `*`. Losing that access or losing MANAGES USERS on a catalog watch that shows users ends the watch with best-effort `reason=watch_access_lost` before the connection closes. | Check `right` and `table`, then request access. |
| PERMISSION_DENIED | `WATCH table REPLICATION` requires REPLICATION on `*`. Losing that right ends the watch with best-effort `reason=watch_access_lost`. | Request REPLICATION and reconnect. |
| PROTOCOL | You send another statement while streaming. | Use a separate connection. |
| SLOT_BUSY | `reason=group_active` means a manual watch conflicts with a member group. `reason=member_busy` means the member name already has a watch or reservation. `reason=group_full` means no unreserved partition is available to a new member. | Release the conflicting watch or wait for its reservation to expire. |
| SLOT_BUSY | `reason=slot_attached` means a member join conflicts with a manual watch, a requested partition already has a watcher or several watches hold the requested partitions during TAKEOVER. `reason=takeover_pending` means a handoff is in progress. | Close the existing watcher, watch other partitions, or let the handoff finish. |
| SLOT_LOST | `retention_limit` means retained history is unavailable, and `schema_filter` means a projected column was dropped. An open watch ends with `reason=slot_watch_failed` and reports the underlying loss in `slot_reason` when known. Dropping the slot can also end its watch. | Rebuild state and recreate the slot. |
| TIMEOUT reason=ack_timeout | At a clean frame boundary, the slot watch reports an expired ACK deadline before closing. | Resume from the last applied position. |

[Feed reference index](../FEED.md)
