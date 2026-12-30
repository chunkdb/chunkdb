# Ending a watch

Watches have no idle timeout. UNWATCH finishes the stream with OK. A [member rebalance](slot-members.md) can end a watch with a `rebalance` push.

DROP TABLE ends a non-slot table watch with `NO_TABLE reason=watch_table_dropped`. A fence, recovery, swap, rename or promotion can end it with `INTERNAL reason=watch_feed_failed`. A failure on an open slot watch uses `reason=slot_watch_failed`. See [connection-closing replies](connection-closing-replies.md) for the codes and additional fields.

A slot watch on the leader of a replication group ends with `INVALID_ARGUMENT reason=not_leader leader_id=... leader_endpoint=...` when the leadership moves. After a [transfer](replication-group.md#leadership-transfer) or a planned stop the reply names the next leader. The slot is not lost. Attach to it again on the new leader, and expect changes after its last saved position again. See [slot delivery](../reference/feed/slot-delivery.md#in-a-replication-group).

Reconnect with the saved epoch and revision. After a rename or swap, check which table the name now identifies and handle `resync` if the position cannot continue.

Losing READ on the table ends an ordinary or slot watch with a best-effort `NO_TABLE reason=watch_access_lost`. The same reply ends a watch of another user's slot after loss of ADMIN on `*`. A catalog watch ends with `PERMISSION_DENIED reason=watch_access_lost` when its user loses MONITOR and ADMIN on `*`, or MANAGES USERS when it shows users. An open replication watch loses access with best-effort `PERMISSION_DENIED reason=watch_access_lost right=REPLICATION table=*`. A dropped user receives a best-effort `AUTH_REQUIRED reason=user_dropped`. See [users](../USERS.md#rights).

See [change feed](../CHANGE_FEED.md) for catch-up, resync, retention and consumer recovery.
