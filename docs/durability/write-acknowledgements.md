# What success means

A write-ahead log (WAL) holds changes for recovery. A checkpoint saves a chunk image. In the synced modes, the server syncs the image and its directory entry before removing the WAL it replaces.

| Operation | After a successful reply |
| --- | --- |
| Write in `relaxed` | The change is applied in memory. A process crash can lose changes still in a WAL batch. Power loss can also lose written but unsynced changes. |
| Write in `fsync-wal` | Before success, a changed ordinary write is covered by a synced redo group on a table with `shared_durability_log`, or by the native WAL and required directory entries on other tables. A conditional write syncs its native WAL frame and any new directory entry. |
| Write in `fsync-checkpoint` | The same acknowledgement and checkpoint durability as `fsync-wal`. |
| Transaction COMMIT | All changed chunks in all its tables commit together, durably, in every mode. Separate writes have separate outcomes. |
| Write or COMMIT with an [ID](../protocol/request-ids.md) | The change and its ID are durable together in every mode. |
| [Area writes and SET CHUNKS](../reference/chunks/area-writes.md) | Outside a transaction each statement durably commits all its changed chunks together in every mode, including `relaxed`. |
| Follower APPLY | A data push commits its chunks durably in every mode. A progress-only push advances the live position and can be lost on restart. |
| FLUSH WAL | Earlier acknowledged writes across the tables are durable in every mode. Concurrent writes acknowledged after the barrier begins may need another barrier. |
| PROMOTE TABLE | The applied cut, new primary role and new epoch are durable together under the existing table name. |
| Write or COMMIT in a group with [synchronous writes](replication-group.md#synchronous-writes) | A majority of voters has the change in a synced log, in every durability mode of the table. |

Writers on different chunks of a marked table can share one log sync. An acknowledgement requires a synced complete group even when that group uses prewritten space. On restart, an incomplete final group and unmatched tentative native frames are discarded. If a group sync fails or a checkpoint cannot confirm that WAL removal is durable, the table refuses writes until [RECOVER TABLE](../reference/tables/recovery.md) or a writer restart. A successful FLUSH WAL syncs the tracked native WALs and directory entries. See [Shared durability log](../storage-format/shared-durability-log.md) and [Feature activation](../reference/tables/feature-activation.md).

A checkpoint that publishes a changed coordinate-index count syncs its image and directory even in relaxed mode, then syncs the replacement count file before removing or archiving the WAL. Recovery derives the live count from committed chunk state. A failure specific to publishing or removing the derived count file leaves the WAL in place and the table serving. A later checkpoint retries the publication or collects the empty chunk.

By default the server queues due checkpoints for relaxed tables on maintenance workers. A successful write reply can precede the checkpoint. Writes at the per-chunk backlog bound can wait for the worker, even while the checkpoint is queued. Group-commit batch drains and waiting for a durable revision range can also delay a write. Clean shutdown flushes pending batches and leaves queued checkpoint work in replayable WALs. Use [`--foreground-relaxed-checkpoints`](../SERVER_FLAGS.md#directory-and-shared-resources) to run due checkpoints inline.

Conditional SET CHUNK makes the chunk's earlier acknowledged writes durable before attempting the change, in every mode. Its own data follow the table above, so in relaxed mode they can still be lost.

Outside a transaction, a changing `SET CHUNK ... BLOCKS` publishes one chunk revision and one WAL frame for the complete edit list.
Without IF it has the ordinary write guarantees in the table above. With IF, or as `SET CHUNK ... META`, it also makes the chunk's earlier acknowledged writes durable first.
The new frame can still be lost in relaxed mode, in which case recovery loses all the edits in that frame together.
In synced modes the frame is synced before success. Inside a transaction the edits become durable together at COMMIT.

In a [protocol pipeline](../protocol/reply-encoding.md#pipelined-replies), each executed statement follows its own durability rules. A reply from a statement that entered its irreversible decision can share a transport write with earlier replies. The server finishes sending it before starting another statement on that connection. Losing the connection before receiving the reply can leave the write outcome unknown.
