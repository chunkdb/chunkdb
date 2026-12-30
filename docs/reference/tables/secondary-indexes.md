# Secondary indexes

```cql
CREATE INDEX [IF NOT EXISTS] name ON table (column [PREFIX n])
DROP INDEX [IF EXISTS] name ON table
```

Both statements return `OK` and require ADMIN on the named table. They run on a server started without `--read-only`, outside transactions and migration units.
Before the first CREATE INDEX, an administrator with ADMIN on `*` must run ENABLE FEATURE 'secondary_indexes'. `RESTORE TABLE` of an indexed table requires that feature in the destination directory.
Index names are lowercase identifiers of at most 63 bytes, unique within the table. A table can have up to 16 indexes, each on one block column. A fixed-width key can be at most 256 bytes. A text or bytes index requires `PREFIX n`, with `n` from 1 to 256, and keeps up to the first `n` bytes of each value. Collation is unsigned bytewise. A text prefix can end inside a UTF-8 character.
Drop an index before dropping, renaming or changing the type of its column.
Followers can have local index definitions, and APPLY maintains their entries.
Indexed writes on the same table share staging space. Large writes can take longer and require temporary disk space in the index directories while the server sorts their entries.

CREATE INDEX builds from existing chunks on a dedicated worker while other connections can read and write the table. Changes made during the scan are included when the index becomes ready. CREATE INDEX returns OK after publication. The server drains active requests before it starts capture and again before it publishes the result.
Outside a transaction, DESCRIBE shows `chunks_done` and an estimated `chunks_total` during the build. SHOW CONNECTIONS shows those counts for the waiting CREATE INDEX. Queries can use the index once its state is `ready`.
DROP INDEX cancels an in-progress build and waits for it to finish. The CREATE INDEX connection receives `reason=index_build_cancelled`. The same error is returned if the changes to the table since the build began reach the capture limit of 64 MiB of estimated replacements. Create the index again when the table has fewer writes. In a replication group the limit applies on every member until the slowest one is ready. Chunk writes continue in that case. CANCEL, KILL CONNECTION, or a statement timeout before publication also cancels the build. A writer restart discards a build whose definition was never published.
If the server cannot confirm the manifest replacement is durable, it returns OUTCOME_UNKNOWN with `stage=index_manifest` and fences the table. RECOVER TABLE or a restart settles the definition.
If a definition change is durable and the table cannot resume service, the reply is INTERNAL with `reason=index_ddl_committed`. Run RECOVER TABLE to reopen the table.
Writer startup [rebuilds missing or damaged indexes](../../durability/secondary-indexes.md#recovery-and-verification) from recovered chunks. If index recovery fails, the affected table is fenced until RECOVER TABLE succeeds.
IF NOT EXISTS succeeds when the index name exists, and IF EXISTS succeeds when the index name is absent. An unguarded conflict or missing name returns INVALID_ARGUMENT with `reason=index_exists` or `reason=index_not_found`.
One build runs per server and one CREATE INDEX request can wait for it. Further requests receive BUSY with `reason=index_build_capacity`.

In a [replication group](../server/replication-group.md#take-writes-with-a-quorum) with synchronous writes both statements run on the leader. CREATE INDEX returns OK when every member that follows the leader has built the index. If one of them cannot, the reply is INVALID_ARGUMENT with `reason=index_build_failed` and the `member`, and no member has the index. Until CREATE INDEX returns, other changes of the table receive `reason=index_build_in_progress`. Run ENABLE FEATURE 'secondary_indexes' on the leader if the group lacks the feature.

DESCRIBE adds an `indexes` array when the table has indexes.
Each entry has `name`, `column`, `prefix` (an integer for a prefix index and null for a fixed-width index), and `state` (`building` or `ready`). A building entry includes its chunk counters.
Publication and removal of a ready index change the committed array in [WATCH CATALOG](../feed/watch-catalog.md#watch-catalog), which emits a table `alter`.
[GET BLOCKS by value](../blocks/block-value-lookups.md) and [larger rectangular GET BLOCKS filters](../chunks/chunk-statements.md#arguments) can use these indexes in and out of transactions. Read-only servers can use index definitions loaded when the table opened and refresh their persisted coverage after writer checkpoints. [EXPLAIN](../blocks/explain.md) shows whether a read uses an index and with which bounds.

[Table reference index](../TABLES.md)
