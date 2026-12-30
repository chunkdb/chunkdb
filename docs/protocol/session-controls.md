# Session controls

`SHOW CONNECTIONS` returns an array of maps containing `id`, `user`, `peer`, `state`, `statement`, and `progress`.
An unauthenticated user or an idle statement is represented by NULL in its field.
The `state` values are `handshake`, `idle`, `queued`, `running`, `writing`, `watch`, and `closing`.
A statement that waits behind [AFTER](read-positions.md) is `queued`.
`progress` is NULL unless the active statement reports progress. RESTORE TABLE, BACKUP STREAM and CHECK TABLE report integers `files_done`, `files_total`, `bytes_done`, and `bytes_total`, in that order.
RESTORE TABLE reports files and bytes copied while the statement runs. BACKUP STREAM reports file contents sent to the transport, including while its state is `writing` and excluding headers, checksums and framing.
CHECK TABLE uses the file fields for chunk counts and reports zero for both byte fields.
CREATE INDEX reports `chunks_done` and `chunks_total` as unsigned integers, with all four file and byte counters set to zero. Progress clears when the statement completes.
The reply includes every authorized connection within a 1048576-byte response limit or fails with `OUT_OF_RANGE reason=response_limit` without a partial listing.
When the server's output reserve for listings is held by unread listings, it receives `BUSY reason=reply_budget`; logins and other replies do not draw from that reserve.
Users control sessions belonging to their current user incarnation; ADMIN on `*` may control every session, and MONITOR may list every session.

`CANCEL id` returns `{cancelled: bool}` and accepts cancellation only before the target statement enters its irreversible decision.
Missing, unauthorized, idle, decision-entered and self targets return false.
An accepted cancellation normally ends that statement with `CANCELLED applied=false` and leaves the connection available for its next request. During a started BACKUP STREAM reply it closes the connection.
`KILL CONNECTION id` returns `{killed: bool}` and closes the target after any decision-entered statement completes.
Missing or unauthorized targets return false.
If KILL wins before a queued or running statement enters its decision and its reply has yet to start, the server attempts a bounded `CANCELLED applied=false reason=connection_killed` reply on the target before closing.
An accepted self-KILL adds `reason: "self_kill"` to the reply map before closing.
KILL closes a pending read-only reply immediately and releases its retained state.
Once WATCH replies, its initiating statement has completed and CANCEL returns false. KILL closes the watch, releases its subscription and frees any manual slot claim. A killed member follows the group's disconnect timeout.
