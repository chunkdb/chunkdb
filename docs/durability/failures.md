# Failures

An ordinary rejected write is unapplied unless the server reports OUTCOME_UNKNOWN. An unknown outcome means the durable result could not be confirmed. A write or transaction with a [request ID](../protocol/request-ids.md) can be sent again after the writer has recovered. A visible transaction commit marker whose directory sync fails is left for recovery. Cleanup failure after a durable commit preserves the committed reply. If a required intent-cleanup or live-data checkpoint sync fails at that point, later writes are fenced.

A `CANCELLED applied=false reason=connection_killed` reply confirms that a queued or running statement stopped before its commit decision. When a connection closes without a complete reply after the decision, the client may have an unknown outcome. See [connection-closing replies](../protocol/connection-closing-replies.md#connection-closing-replies).

If a visible transaction commit record cannot be made durable, COMMIT reports an unknown outcome and fences the table before releasing its chunk locks.
Writers already waiting on any changed chunk are refused before they can append behind its rollback boundary.
A conditional chunk write is refused only after its WAL frame is absent or a synced cut removed it, so it stays refused after a crash or power loss in every mode. If the cut or its sync fails, the write reports `OUTCOME_UNKNOWN stage=wal_append_repair` and the table is fenced before the chunk's lock is released. Recovery keeps the frame if it is whole and discards it otherwise.
A crash before the reply can leave a conditional or ordinary write applied or unapplied, never partly applied. A write you find applied after such a crash may have reached the WAL without a sync, so a later power loss can still remove it. A new conditional write to the chunk makes that state durable first.
A failed sync of an earlier WAL boundary fences the table and rejects the pending conditional write or COMMIT before it appends.
FLUSH WAL and slot passes wait for overlapping boundary syncs to finish before reporting success or publishing a frontier.
An APPLY retry against a fenced follower returns INTERNAL until recovery resolves the follower's state.

A required sync failure on a live WAL, image or authoritative table metadata, including a directory sync to publish it, fences that table for writes, barriers and slot advancement. A later successful sync alone cannot establish durability for data the failed writeback may have discarded. Coherent reads can remain available. Use [RECOVER TABLE](../reference/tables/recovery.md) or restart the writer, then determine the application outcome before retrying.

Writer recovery can trim a crash-shaped incomplete WAL tail or roll back to a recorded boundary. Malformed headers and damaged interior frames are refused, and recovery checks every rollback boundary before it changes a WAL.

Keep `chunkdb.version` and `.chunkdb.initialized` with the table. A missing or invalid clock in an initialized table, an invalid initialized marker, or both records missing from a directory that holds chunk files refuses writer opening. A valid clock can recreate a missing marker. Startup leaves the refused files unchanged. Restore a consistent backup or [rebuild the version clock offline](../REBUILD_VERSION_CLOCK.md) after resolving any inventory access or traversal error. Read-only inspection reports an unknown completed revision as null.
