# Secondary indexes

```cql
CREATE INDEX [IF NOT EXISTS] name ON table (column [PREFIX n])
DROP INDEX [IF EXISTS] name ON table
```

Both statements return `OK` and require ADMIN on the named table. They run on a read-write server with exclusive access to the data directory, outside transactions and migration units.
Before the first CREATE INDEX, an administrator with ADMIN on `*` must run ENABLE FEATURE 'secondary_indexes'. `RESTORE TABLE` of an indexed table requires that feature in the destination catalog and a single writer.
Index names are lowercase identifiers of at most 63 bytes, unique within the table. A table can have up to 16 indexes, each on one block column. A fixed-width key can be at most 256 bytes. A text or bytes index requires `PREFIX n`, with `n` from 1 to 256, and keeps up to the first `n` bytes of each value. Collation is unsigned bytewise. A text prefix can end inside a UTF-8 character.
Drop an index before dropping, renaming or changing the type of its column.
Followers can have local index definitions, and APPLY maintains their entries.
Indexed writes on the same table share staging space. Large writes can take longer and require temporary disk space in the index directories while the server sorts their entries.

CREATE INDEX waits for the table's active work and holds the table while it builds the index from existing chunks. SHOW CONNECTIONS reports `chunks_done` and `chunks_total` while it builds.
CANCEL, KILL CONNECTION or a statement timeout before publication leaves the definition absent and removes the owned build files.
If the server cannot confirm the manifest replacement is durable, it returns OUTCOME_UNKNOWN and fences the table. RECOVER TABLE or a restart settles the definition.
If the definition is durable and reopening fails, the reply is INTERNAL with `reason=index_ddl_committed`. Run RECOVER TABLE to reopen with the committed definition.
Writer startup preserves index directories with damaged ownership records and rebuilds their indexes in replacement directories. If index recovery fails, the affected table is fenced until RECOVER TABLE succeeds.
IF NOT EXISTS succeeds when the index name exists, and IF EXISTS succeeds when the index name is absent. An unguarded conflict or missing name returns INVALID_ARGUMENT with `reason=index_exists` or `reason=index_not_found`.

DESCRIBE adds an `indexes` array when the table has indexes.
Each entry has `name`, `column`, `prefix` (an integer for a prefix index and null for a fixed-width index), and `state` (`ready`).
CREATE INDEX and DROP INDEX change that same array in [WATCH CATALOG](../feed/watch-catalog.md#watch-catalog), which emits a table `alter`.
[GET BLOCKS by value](../blocks/block-value-lookups.md) and [larger rectangular GET BLOCKS filters](../chunks/chunk-statements.md#arguments) can use these indexes.

[Table reference index](../TABLES.md)
