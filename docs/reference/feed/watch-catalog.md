# WATCH CATALOG

WATCH CATALOG streams changes to tables, columns, indexes, users, grants and slots.
It needs MONITOR or ADMIN on `*`; users, grants and slot owners appear only with MANAGES USERS.
The reply is `{epoch, revision}`: the catalog epoch, and the catalog revision the watch starts at; one revision of an epoch names one catalog state.
Without `AFTER`, the first push is a catalog snapshot with one `create` per available visible table, user and slot.
Each catalog statement that reaches its decision takes the next revision when it ends, including one that then changed nothing or failed.
A statement refused or cancelled before its decision takes no statement revision.
An event carries what a statement changed, under its revision. When statements overlap, the feed waits for them to settle and can publish their combined changes at a later revision.
When no visible change is pending, `[progress, epoch, revision]` advances the watch to the latest known revision.
A progress push or a later visible change can advance past several revisions that changed nothing the watch can see.
An event is `[catalog, epoch, revision, commit_time_ms, user, events, txn, whole, marker]`, with `txn` null. `whole` is true for a complete table topology snapshot. The appended bulk string `marker` is `snapshot` for complete table topology, `delta` for changes, or `incomplete` when there is an overlapping decision, an unread table identity, or a namespace change awaiting recovery. A snapshot captures table names and epochs together. Temporarily unreadable slots can be absent and appear in a later event. `user` names the user whose statement sent the event and is null in snapshots, combined refreshes and watches without MANAGES USERS.
Each entry of `events` is a map of `kind` (`table`, `user` or `slot`), `action` (`create`, `alter` or `drop`), `name`, `table` (the table of a slot, null otherwise) and `data`, the object after the change, null for `drop`.
A table's `data` is its committed DESCRIBE map without `revision`. Changes to columns, CHECK constraints, ready indexes and options appear as `alter`. An index enters the table record when CREATE INDEX publishes its definition. DROP INDEX removes the committed definition. Above schema version 1, the map also carries the published `block_schema` and `chunk_schema` bulk strings with the complete [manifest schema histories](../../storage-format/schema-history.md). These exclude pending narrowing and CHECK changes.
A user's `data` is its SHOW USERS map, so GRANT and REVOKE appear as `alter` of the user; a table rename or drop also changes the users whose grants follow it.
A slot's `data` carries its `owner` and its SHOW SLOTS `filters` map, including `area`, `areas` and `channels`.
Changes to a slot's position, lag or loss state leave its catalog record as it was.
RENAME TO appears as `drop` of the old name and `create` of the new one, SWAP TABLES as `alter` of both names. A combined refresh can report replacement at the same name as an `alter` with a new epoch.
An unresolved namespace change holds deltas until RECOVER TABLE or writer restart settles it.
A table that cannot be read without waiting, such as one ALTER TABLE is reopening or one that is fenced, keeps its published records; its changes follow in a later event.
The server keeps at most `--feed-buffer-bytes` (default 67108864) of catalog events for all catalog watches together; a table's `feed_buffer_bytes` does not apply.
A watch further behind receives `[resync, epoch, revision, null, null]` and then a fresh catalog snapshot.
Catalog watches count against `--max-watches`, and a connection that already watches cannot start another watch.
With the directory feature `catalog_revision`, which new directories have, the epoch and revision survive restarts.
Without the feature, each start has a new epoch.
WATCH CATALOG requires a server started without `--read-only`.
`AFTER epoch revision` continues from your last event or progress: with the current epoch and the current revision, or a revision the server still holds, it sends only later events.
With another epoch or revision it sends `resync` and then a fresh catalog snapshot. After a restart only the current revision continues.
A start after a crash during a catalog statement moves to the next revision, and a restored backup starts a new epoch.
A change across restarts to the user records or to `--feed-buffer-bytes` or `--slot-max-bytes` makes a watch at the old position rebuild its catalog.
AFTER resumes the view the watch had: after MANAGES USERS of its user changed, watch without AFTER, since the server cannot tell.
A filesystem rollback or a cold copy of the data directory keeps the epoch: a consumer that was away from such a directory must watch without AFTER.
`CATALOG` after WATCH is a keyword, so a table cannot be named `catalog`.
The watch ends with `PERMISSION_DENIED reason=watch_access_lost` when the user loses MONITOR and ADMIN on `*`, or MANAGES USERS when it shows users. A dropped user gets `AUTH_REQUIRED reason=user_dropped`.
If the server cannot read the catalog after a change, the watch ends with `INTERNAL reason=watch_feed_failed`. Watch again to receive a fresh snapshot.
The server sends these replies if the socket can take them and then closes the connection.
UNWATCH ends the catalog stream.
WATCH AREA receives INVALID_ARGUMENT and leaves the catalog stream open.

[Feed reference index](../FEED.md)
