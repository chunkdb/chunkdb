# CREATE TABLE, ALTER TABLE, DROP TABLE, RECOVER TABLE, CHECK TABLE, SWAP TABLES, SHOW TABLES, DESCRIBE, SHOW STATUS, ENABLE FEATURE, CREATE INDEX, DROP INDEX, PROMOTE TABLE

You define a table's columns, inspect its schema, check its files, and change or remove it.
A schema defines the names, types, defaults, and nullability of its columns.

## Examples

These examples create `schema_demo`; use a server where that table does not exist.

```cql docs-check session=main
CREATE TABLE schema_demo (kind u8, name text(16) NULL) CHUNK 2 x 2
SHOW TABLES
DESCRIBE schema_demo
ALTER TABLE schema_demo ADD COLUMN light u4 DEFAULT 15
ALTER TABLE schema_demo RENAME COLUMN name TO label
ALTER TABLE schema_demo ALTER COLUMN kind TYPE u16
ALTER TABLE schema_demo ALTER COLUMN label SET DEFAULT 'none'
ALTER TABLE schema_demo ADD CHECK (kind < 1000)
ALTER TABLE schema_demo DROP CHECK kind_check
ALTER TABLE schema_demo SET var_max_chunk_bytes = 2097152
ALTER TABLE schema_demo DROP COLUMN light
ALTER TABLE schema_demo RENAME TO schema_renamed
CHECK TABLE schema_renamed
DROP TABLE schema_renamed
```

```output
OK
1) schema_demo
table = schema_demo
version = 1
chunk = 2 x 2
large = 8 x 8
epoch = <epoch>
revision = 0
dims = 2
columns:
  kind u8
  name text(16) NULL
options:
  durability_mode = relaxed
  checkpoint_updates = 256
  checkpoint_wal_bytes = 1048576
  wal_group_commit_updates = 8
  checkpoint_compression = none
  var_max_chunk_bytes = 1048576
  feed_buffer_bytes = 67108864
  slot_max_bytes = 1073741824
OK
OK
OK
OK
OK
OK
OK
OK
OK
chunks = 0
damaged = []
OK
```

SHOW TABLES also lists any other tables you have created.

## Syntax

```text
CREATE TABLE [IF NOT EXISTS] table (column type [NULL] [REQUIRED] [DEFAULT value | DEFAULT COMMIT_TIME] [CHECK [name] (condition) ...], ...)
  [CHUNK width x height [x depth]] [LARGE width x height [x depth]]
  [CHUNK COLUMNS (column type [NULL] [REQUIRED] [DEFAULT value], ...)] [CHECK [name] (condition) ...] [WITH option = value, ...]
ALTER TABLE table ADD COLUMN [IF NOT EXISTS] column type [NULL] [REQUIRED] [DEFAULT value | DEFAULT COMMIT_TIME]
ALTER TABLE table DROP COLUMN [IF EXISTS] column
ALTER TABLE table RENAME COLUMN column TO name
ALTER TABLE table ADD CHUNK COLUMN [IF NOT EXISTS] column type [NULL] [REQUIRED] [DEFAULT value]
ALTER TABLE table DROP CHUNK COLUMN [IF EXISTS] column
ALTER TABLE table RENAME CHUNK COLUMN column TO name
ALTER TABLE table ALTER COLUMN column TYPE type [USING CLAMP | DEFAULT | TRUNCATE]
ALTER TABLE table ALTER COLUMN column (SET DEFAULT value | SET DEFAULT COMMIT_TIME | DROP DEFAULT)
ALTER TABLE table ALTER COLUMN column (SET NULL | DROP NULL | SET REQUIRED | DROP REQUIRED)
ALTER TABLE table ADD CHECK [name] (condition)
ALTER TABLE table DROP CHECK [IF EXISTS] name
ALTER TABLE table SET option = value
ALTER TABLE table RENAME TO name
DROP TABLE [IF EXISTS] table
RECOVER TABLE table
CHECK TABLE table [CHUNK cx cy | AREA cx0 cy0 TO cx1 cy1 | AREA AROUND cx cy RADIUS r]
SWAP TABLES table, table
SHOW TABLES
DESCRIBE table
SHOW STATUS
ENABLE FEATURE (name | 'name')
PROMOTE TABLE name
```

## Arguments

- CQL table names match `[a-z][a-z0-9_]*` and are at most 64 bytes. See the reserved names below.
- `column`: `[a-z_][a-z0-9_]*`, at most 63 bytes.
- `NULL`: the column accepts a missing value, distinct from an absent block.
- `REQUIRED`: SET BLOCK must supply a REQUIRED block column when creating a block, even if it has a default. The first write to a chunk must supply a REQUIRED chunk column only if it has no default. NULL and REQUIRED are mutually exclusive.
- `DEFAULT`: the value used when a column may be omitted while creating a block or initializing a chunk.
- `DEFAULT COMMIT_TIME`: a `u64` column that is not NULL takes, in Unix milliseconds, the time of each commit that creates the block or changes another of its values; see [Commit time](#commit-time).
- `CHUNK`: blocks per chunk, default `16 x 16`; a third side selects a three-dimensional table, and geometry is fixed after creation.
- `LARGE`: chunks per disk file group. The default is `8 x 8` for 2D and `8 x 8 x 1` for 3D. An explicit LARGE must have the same number of dimensions as CHUNK.
- `CHUNK COLUMNS`: one metadata row per chunk, with an independent column namespace and stable IDs.
- CREATE TABLE accepts CHUNK, LARGE, CHUNK COLUMNS and WITH in any order, once each, and can also take multiple table-level CHECK clauses. Column attributes NULL, REQUIRED and DEFAULT can appear in any order.
- `IF NOT EXISTS` and `IF EXISTS`: skip an existing or absent object without comparing its definition; usual rights still apply.
- `USING CLAMP`: narrow numeric values to the nearest supported value.
- `USING DEFAULT`: replace values that do not fit with the column's default.
- `USING TRUNCATE`: shorten text, bytes, or bits to the new bound.
- `SET DEFAULT` and `DROP DEFAULT`: change the value new blocks take for an omitted column; `SET DEFAULT NULL` drops the DEFAULT of a NULL column.
- `SET NULL` and `DROP NULL`: let the column hold NULL, or no longer; DROP NULL first checks every stored value.
- `SET REQUIRED` and `DROP REQUIRED`: whether new blocks must give the column.
- `RENAME TO`: the table's new name, under the same rules as `table`.
- `CHECK`: a [condition](../CQL.md#conditions) every present block must not make false; `name` follows the `column` rules.
- `CHUNK`, `AREA`: the chunks CHECK TABLE checks, every chunk when omitted; a three-dimensional table takes a third coordinate.

| Type | Values |
| --- | --- |
| `uN` | Unsigned integers, N from 1 through 64 |
| `iN` | Signed integers, N from 2 through 64 |
| `bool` | TRUE or FALSE |
| `f32`, `f64` | Floating-point values, including inf and nan |
| `bits(N)` | Exactly N binary digits, N from 1 through 65535 |
| `text(max)` | UTF-8 text with at most max bytes |
| `bytes(max)` | Uninterpreted bytes with at most max bytes |

Reserved table names are `con`, `prn`, `aux`, `nul`, `com0` through `com9`, and `lpt0` through `lpt9`.
CREATE TABLE, ALTER TABLE ... RENAME TO and RESTORE TABLE also refuse the name `catalog`, which [WATCH CATALOG](FEED.md#watch-catalog) reserves; a table of that name made before keeps working but cannot be watched.

## Options

| Option | Meaning |
| --- | --- |
| `durability_mode` | `'relaxed'`, `'fsync-wal'`, or `'fsync-checkpoint'`; see [Durability](../DURABILITY_CONTRACT.md). |
| `checkpoint_updates`, `checkpoint_wal_bytes` | Updates or WAL bytes that trigger checkpoints. |
| `wal_group_commit_updates` | Writes per WAL batch. |
| `checkpoint_compression` | `'none'` or `'zrle'` for new images. |
| `var_max_chunk_bytes` | Encoded text and bytes across both column domains of a chunk. The default is 1048576 bytes. |
| `feed_buffer_bytes` | Live feed history and output; default 67108864 bytes. |
| `slot_max_bytes` | Retained history per durable slot; default 1073741824 bytes. |
| `follower` | Standalone CREATE TABLE only. Takes the primary table's nonzero epoch as a quoted string of 32 hex digits and requires REPLICATION and the `feed_slots` table feature. The table takes writes through [APPLY](FEED.md#apply). |
| `expire_column` | A `u64` block column, as a name or quoted name, holding expiry times in Unix milliseconds for sweeps on primary tables. Use `NULL` or `''` to disable expiry, the default. See [Expiry](#expiry). |
| `max_disk_bytes` | Bytes the table's files may take before its writes answer `DISK_FULL reason=max_disk_bytes`; unset by default, and `0` removes it. |

On a directory where the feature is disabled, an administrator can run `ENABLE FEATURE 'feed_slots'` before creating a follower.
The checkpoint thresholds, WAL batch threshold, feed budget and slot budget must be positive integers. WITH rejects duplicate option names.
DESCRIBE lists `max_disk_bytes` only when the table sets it; see [Server flags](../SERVER_FLAGS.md#disk-space) for when it is checked.
Unset limits inherit server defaults each time the table opens; explicit table values persist across restarts.
DESCRIBE reports effective limits; changing another option preserves whether a limit inherits.
See [Server flags](../SERVER_FLAGS.md#persisted-table-options) for option defaults and ranges.

## Returns

- CREATE, ALTER, and DROP: `OK`, including authorized conditional no-ops.
- RECOVER TABLE: `OK` once the table serves again, or is gone because its directory is.
- CHECK TABLE: `chunks`, the chunks with files it checked, and `damaged`, one entry per damaged chunk with its `chunk` coordinates, the damaged `file` relative to the table directory, and the `code` and `detail` that `chunkdb_verify` reports.
- SWAP TABLES: `OK` once each name serves the other table.
- RENAME TO: `OK` once the new name serves the table.
- SHOW TABLES returns accessible names in ascending order, including fenced tables.
- DESCRIBE returns `table`, `version`, `columns`, `chunk`, `large`, `options`, `epoch`, `revision`, `dims`, and `chunk_columns`, followed by any of `checks`, `indexes`, and `fenced` in that order. Each check has `name` and `expression`. Each column map has `id`, `name`, `type`, `null`, `required`, and `default`. `default` is null for an omitted default and the string `COMMIT_TIME` for DEFAULT COMMIT_TIME.
  The options map has `durability_mode`, `checkpoint_updates`, `checkpoint_wal_bytes`, `wal_group_commit_updates`, `checkpoint_compression`, `var_max_chunk_bytes`, `feed_buffer_bytes`, and `slot_max_bytes`, followed by any of `follower` (true), `expire_column` and `max_disk_bytes`.
- SHOW STATUS returns `version` (HELLO's `server_version`), `uptime_ms`, `read_only`, `directory`, `tables`, `fenced`, and `activation_pending`. The `directory` map contains `enabled`, `compat`, `ro_compat`, and `incompat`. Each `tables` entry has `name`, `state`, `reason`, and those same four feature fields, `role` (`primary` or `follower`), and `epoch`. Each `fenced` entry has `name` and `reason`.
  With `--archive-dir` or `--archive-command`, SHOW STATUS appends `archive` with `mode` (`dir` or `command`), `last_seal_ms` (the last seal's capture time), `error` (null after a successful pass), `staged_bytes` (bytes waiting to ship), and `tables` (maps with `name`, seal `revision` and `time_bound_ms`). A positive time bound certifies WAL commit times strictly below it. Zero means the seal certifies only the revision.
- PROMOTE TABLE returns `table`, the new `epoch`, the previous `parent_epoch`, and the `fork_revision` through which the follower had applied.

The `version` field describes the schema; `revision` describes the completed commit frontier within `epoch`.
The frontier can include terminal gaps from abandoned reservations and recovery.
Read-only servers return null for revision because they cannot establish the writer's completed frontier.
A fenced table also returns null for revision.
The `dims` field is 2 or 3 and determines coordinate and geometry tuple lengths.
The `chunk_columns` list uses the same column-description maps as `columns`.

## Secondary indexes

```cql
CREATE INDEX [IF NOT EXISTS] name ON table (column)
DROP INDEX [IF EXISTS] name ON table
```

Both statements return `OK` and require ADMIN on the named table. They run on a read-write server with exclusive access to the data directory, outside transactions and migration units.
Before the first CREATE INDEX, an administrator with ADMIN on `*` must run ENABLE FEATURE 'secondary_indexes'. `RESTORE TABLE` of an indexed table requires that feature in the destination catalog and a single writer.
Index names are lowercase identifiers of at most 63 bytes, unique within the table. A table can have up to 16 indexes, each on one fixed-width block column with a key at most 256 bytes.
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
Each entry has `name`, `column`, `prefix` (null), and `state` (`ready`).
CREATE INDEX and DROP INDEX change that same array in [WATCH CATALOG](FEED.md#watch-catalog), which emits a table `alter`.
[GET BLOCKS by value](BLOCKS.md#find-blocks-by-value) and [larger rectangular GET BLOCKS filters](CHUNKS.md#arguments) can use these indexes.

## Errors

| Error | When | What to do |
| --- | --- | --- |
| TABLE_EXISTS | A table already exists. | Use another name, IF NOT EXISTS, [MIGRATE](MIGRATIONS.md), or DROP TABLE. |
| NO_TABLE | A table is absent or inaccessible. | Check its name and rights. |
| PERMISSION_DENIED | You lack ADMIN on the table, on both tables for SWAP, or for CREATE and RENAME TO on the new name, a matching prefix, or all tables; CHECK TABLE also accepts MONITOR. | Request access. |
| INVALID_ARGUMENT | A name, type, default, conversion, or option is invalid, or RECOVER TABLE names a table that is not fenced. | Correct the reported argument. |
| INTERNAL | The table is fenced: `table 'name' is fenced: reason; run RECOVER TABLE name`. | Run RECOVER TABLE. |
| INVALID_ARGUMENT | RECOVER TABLE finds stored options that differ from the server's option flags. | Restart the server without those flags, or with the stored values. |
| INTERNAL | A migration with an unknown outcome fences every table. | Restart the server; see [Migrations](MIGRATIONS.md#errors). |
| INVALID_ARGUMENT | You run CREATE TABLE, ALTER TABLE, DROP TABLE, RECOVER TABLE, CHECK TABLE, SWAP TABLES, ENABLE FEATURE, CREATE INDEX, DROP INDEX or PROMOTE TABLE on a server started with `--read-only`. | Run it on a server started without `--read-only`, or use `chunkdb_verify`. |
| INVALID_ARGUMENT | SWAP TABLES names one table twice. | Name two tables. |
| INVALID_ARGUMENT | DROP NULL finds a NULL: `column c cannot drop NULL: block (x, y) holds NULL`. | Set a value in that block, then run DROP NULL again. |
| INVALID_ARGUMENT | An ALTER COLUMN change leaves the column as it is, or makes it both NULL and REQUIRED. | Drop the other attribute first. |
| INVALID_ARGUMENT | DEFAULT COMMIT_TIME names a column that is not `u64` or is NULL, a chunk column, or a type change of such a column. | Use a `u64` column, or DROP DEFAULT before the type change. |
| INVALID_ARGUMENT | `expire_column` names no `u64` column, or DROP COLUMN, a type change or a narrowing would leave it without one. | Set `expire_column = NULL` first. |
| CHECK_FAILED | A write leaves a block for which a check is false, or ADD CHECK finds a stored one: `block (x, y) fails CHECK name (condition)`, with `check=name`. | Change the values, or drop the check. |
| INVALID_ARGUMENT | A check names an unknown column, is not a condition, or uses parameters, chunk columns, NOW() or EXISTS; DROP COLUMN or ALTER COLUMN TYPE ... USING names a column a check reads. | Correct the condition, or drop the check first. |
| TABLE_EXISTS | RENAME TO names a table that exists, or a directory under `tables/` that no table of this server uses. | Use another name, or DROP TABLE that table first. |
| INVALID_ARGUMENT | SWAP TABLES on Windows without the exclusive writer lock. | Open the catalog as a single writer. |
| INTERNAL | The file system on Linux or macOS refuses an atomic directory exchange. | Run the swap on a file system that supports directory exchange. |
| INTERNAL | A Windows swap could not finish and both names are fenced. | Run RECOVER TABLE for both names, or restart the writer. |
| CONFLICT reason=table_changed | An active transaction sees that its table changed. | Refresh the schema and retry from BEGIN. |
| INVALID_ARGUMENT `reason=follower` | A write, a column or check change, COMPACT TOMBSTONES, CREATE SLOT, or a migration that alters the follower or creates a slot on it. | Change the primary and apply its data changes through [APPLY](FEED.md#apply). |
| INVALID_ARGUMENT `reason=epoch_in_use` | CREATE TABLE ... WITH follower names the epoch of a table of this server. | Create the follower on another server. |
| INVALID_ARGUMENT `reason=feature_disabled feature=feed_slots` | CREATE TABLE ... WITH follower requires the `feed_slots` table feature. | Run `ENABLE FEATURE 'feed_slots'`. |
| INVALID_ARGUMENT `reason=not_follower` | PROMOTE TABLE names a writable table. | Check the role and epoch in SHOW STATUS. |
| OUTCOME_UNKNOWN `stage=table_promotion` | Promotion publication requires recovery or the durable successor could not open. | Run RECOVER TABLE or restart the writer, then check the role and epoch. |

## Notes

Changing columns immediately publishes a new schema version; older chunks convert when loaded.
Types can change only within their family: integers, floats, text, bytes, or bits.
Narrowing without USING checks every stored value and refuses the first value that does not fit.
DROP NULL checks every stored value the same way and refuses the first NULL with its block.
While either check runs, writes that the change would refuse are refused already; a restart or RECOVER TABLE drops an interrupted check.
A table restored from a backup taken during a check does not have the check, and keeps the column as it was before it.
SET DEFAULT and DROP DEFAULT change only blocks created later; existing blocks keep their values.
SET REQUIRED applies to new blocks only: existing blocks of a column that is not NULL always hold a value.
You can add REQUIRED without DEFAULT only when no block is present.
For chunk columns, adding REQUIRED without DEFAULT requires no written chunk identity, including retained tombstones.
Block and chunk columns share the table's schema version; changing either domain advances it once.
Chunk metadata uses DEFAULT, otherwise NULL for nullable columns, otherwise zero or empty as its baseline.
A chunk with metadata differing from that baseline is populated even when it has no blocks.

At least one fixed-width column must remain.
A text-only application can use `kind u1 DEFAULT 0` alongside its text column.
DROP TABLE deletes its data, durable slots, and table-specific grants together: after a crash either the table and its grants remain or neither does, and a table created later under the name gets none of them.
It waits for a running backup to pin its tables and save their grants, so a backup holds the table with its grants or neither.
DROP TABLE, SWAP TABLES and RENAME TO wait for a COMMIT that holds a lease on an affected table. If they change a table before COMMIT acquires its leases, a transaction that used that table gets `CONFLICT reason=table_changed`. See [Transaction statements](TRANSACTION_STATEMENTS.md).
Use [Migrations](MIGRATIONS.md) to record repeatable schema changes.

SWAP TABLES exchanges two tables' names. Data, epochs, lineage and durable slots stay with their tables, and grants stay with the names.
It waits for running statements and backups on both tables and makes their acknowledged writes durable first.
CANCEL, KILL CONNECTION or a statement timeout can stop it before it commits to the exchange, and both tables then keep their names.
Watches of either table end with INTERNAL `watched table was swapped; watch it again`.
A consumer that watches the name again sees another epoch, so it resumes by [lineage](../CHANGE_FEED.md) or rebuilds.
Each slot of either table is then reached by another name, so its next watch without AFTER starts with resync.
On Windows, a writer restart finishes an interrupted swap recorded on disk before serving either name.
If a swap fails and fences both names, RECOVER TABLE on either name finishes any pending swap and opens that name. Recover the other name separately or restart the writer.
If only one name stays fenced after the exchange, run RECOVER TABLE for that name.
Each ordinary table records the name floor, a version above every chunk version either name gave before; its chunks written before the swap report it as their version, and its later writes get higher versions.
An IF VERSION write with a version read before the swap is therefore refused with VERSION_MISMATCH, even where a chunk of the other table had the same number; read the chunk again to get the floor, which IF VERSION accepts.
Follower tables continue to report their primary's revisions.

RENAME TO gives a table a new name in one atomic step; data, epoch, lineage and durable slots stay with the table, and the grants on its name move to the new name; prefix and `*` grants stay as they are.
A user with grants on both names keeps the higher right; the old name keeps no grants and is free for a new table.
An ordinary renamed table records the name floor as SWAP TABLES does, above every version a table dropped under the new name gave, and a new ordinary table of the old name starts above the renamed table's versions.
An IF VERSION write with a version read from an earlier table of the name is refused; read the chunk again first.
Revisions used as positions keep their stored values after SWAP TABLES, RENAME TO and RESTORE TABLE: SCAN CHUNKS SINCE, feed and slot positions, lineage fork revisions and the catalog revision.
It waits for running statements and backups on the table and makes their acknowledged writes durable first.
CANCEL, KILL CONNECTION or a statement timeout can stop it before the decision that publishes the grant journal and records the name floor.
A transaction that used the table reports `CONFLICT reason=table_changed` if RENAME wins admission before its COMMIT. An admitted COMMIT keeps its leases until it returns.
Watches end with INTERNAL `watched table was renamed; watch it again`.
A consumer watches the new name and resumes in the same epoch; slots keep their positions.
GRANT and REVOKE wait for a running RENAME TO, so each applies before or after it.
A crash during RENAME TO leaves the table under one of the two names, with the grants on that name only.
A failure to make the rename durable fences both names until RECOVER TABLE of each; when grants move with the table, the server instead refuses catalog statements until a restart, which keeps the grants with whichever name the table then has.
A failure to open the renamed table fences the new name until RECOVER TABLE; the old name is free and keeps no grants.
RENAME TO is not taken inside [MIGRATE](MIGRATIONS.md).

SWAP TABLES, ALTER TABLE ... RENAME TO or RESTORE TABLE can invalidate earlier versions even if the statement fails, so read the chunk again before retrying a conditional write.

DROP TABLE and RENAME TO update grants in an existing users file even when the server runs with `--auth none`.
The grant journal holds both the old and new users files up to the usual 64 MiB users-file limit per image.
If the resulting users file would exceed that limit, the statement is refused before the directory move.

A failure that leaves a table out of service fences it, while other tables keep serving.
Statements on that table return INTERNAL with the fenced message and its reason.
A store that is fail-closed after a durability failure or a failed snapshot generation fences its table too: it still serves reads, and changes return INTERNAL while the server log holds the reason.
A failed feed cleanup fences its table, whose statements return INTERNAL `feed cleanup failed`.
A column narrowing whose last manifest change fails before it is written fences its table; a refused narrowing still returns its refusal.
DESCRIBE of a fenced table shows the definition it served last; the change that fenced it may already be in its files.
RECOVER TABLE does for one fenced table what a server start does for every table.
It waits for the table's running statements and running backups, closes it, drops an interrupted narrowing, DROP NULL or ADD CHECK, and opens it from its files.
It removes interrupted creates, restores and drops for that name only with the exclusive catalog writer lock. A RESTORE TABLE still copying into the name keeps its copy.
A catalog opened with the multiple-process option can share the writer lock with other shared-mode catalogs. An exclusive catalog open is refused while any shared writer holds the lock, and shared-mode opens are refused while an exclusive writer holds it. This exclusion requires each shared writer to run a version that takes the shared lock.
Watches of a table that leaves service end with INTERNAL; watch it again after RECOVER TABLE to resume.
A table whose recovery fails stays fenced and out of service; a restart also recovers it.
A migration with an unknown outcome fences every table; RECOVER TABLE refuses it, and only a restart completes it.

## Manual promotion

Fence the former primary from writes and stop incoming replication before running `PROMOTE TABLE name`. The command requires ADMIN on the table, the `table_lineage` feature, an exclusive writer and a session outside a transaction. It promotes one table at its applied cut and leaves its name and grants in place. Allow free space for a private copy of that table on the same filesystem. Statements on the table wait during promotion. Changes to unrelated names can proceed while the copy is prepared and while the promoted table opens. Recovery checks the complete copy against the guard's inventory and preserves the follower if the check fails.

The new primary has a new epoch. Refresh conditional-write tokens, recreate any slots needed for the new stream, and resume a watch at the parent epoch's exact fork only while the feed can prove continuity. Existing watches end and transactions using the old table conflict. A former primary can rejoin after it has been rebuilt from the current branch as a follower. See [failover](../design/FAILOVER.md) and [durability](../DURABILITY_CONTRACT.md#replication-and-loss-of-a-primary).

## Commit time

A DEFAULT COMMIT_TIME column holds the time of the last commit that created the block or changed another of its values, in Unix milliseconds.
That time is the commit's `commit_time_ms` in the feed protocol and is shared by every block stamped in that commit.
A write that gives the column a value different from the stored one keeps that value and stamps other DEFAULT COMMIT_TIME columns it leaves unchanged.
A write that changes another value and gives this column its stored value, or omits it, stamps it with the commit time.
A write that leaves a block unchanged leaves its stored time as it is, even when the write commits to [publish a message](BLOCKS.md#publish).
Deleting a block removes it with its time.
SET BLOCK, SET CHUNK, transactions and conditional writes all follow these rules.
APPLY preserves the column's stored value from the primary.
Inside a transaction, statements read the stored value, or zero for a new block, until COMMIT stamps the column.
RETURNING NEW of the column returns the stamped time, and is refused inside a transaction.
Checks see the stamped value: those that read the column run when a plain write or SET CHUNK is checked, and in a transaction at COMMIT rather than at the statement.
Blocks that existed before ADD COLUMN or SET DEFAULT COMMIT_TIME hold their stored value, zero for an added column, until their next change.

```cql docs-check session=times
CREATE TABLE seen (v u8, updated u64 DEFAULT COMMIT_TIME, expires u64 NULL) CHUNK 4 x 4 WITH expire_column = expires
ALTER TABLE seen SET expire_column = NULL
DROP TABLE seen
```

```output
OK
OK
OK
```

## Expiry

With `expire_column = c`, the server deletes each block on a primary table whose column `c` holds a time t with 0 < t <= now, in Unix milliseconds.
A follower receives these deletes through [APPLY](FEED.md#apply).
NULL and 0 never expire; for a time to live, write `expires = NOW() + ttl_ms`.
Reads do not filter: an expired block stays visible until its deletion, so test `expires > NOW()` in WHERE when that matters.
The shared maintenance workers sweep each such table, one sweep at a time, the next starting about a second after the previous one ended.
A sweep reads every populated chunk in coordinate order, at most 64 chunks per worker turn, and other tables' work runs between its turns.
Each chunk with expired blocks is one ordinary commit, decided under its chunk lock, so a write that moves the time ahead first keeps its block.
Its change event has user `@expire`, and the WAL, slots and backups see it as any other delete.
A sweep never waits for a schema change, drop or reopen of its table; it skips the table instead, and those wait at most for the running turn.
Expiry deletions follow the table's [durability mode](../DURABILITY_CONTRACT.md).
In `relaxed` mode a crash can lose a deletion whose WAL entry was still batched or unsynced.
After a restart the next sweep starts from the first chunk.
SHOW METRICS reports `chunkdb_expiry_lag_seconds`, `chunkdb_expired_blocks_total` and `chunkdb_expiry_failed_passes_total` per primary table with an `expire_column`; see [Server statements](SERVER.md#notes).

## CHECK TABLE

CHECK TABLE runs the `chunkdb_verify` checks on the image and WAL of each chunk with files, one chunk at a time, while the table serves.
Statements on other chunks do not wait; a statement on a cached chunk waits while that chunk is checked.
It checks the files, not memory: changes not yet written to the WAL are checked once they are.
A WAL tail left by a crash is repaired when the chunk loads and is not damage.
CANCEL, KILL CONNECTION, a statement timeout or server shutdown stops the check without a result, including during file listing or WAL replay.
SHOW CONNECTIONS shows the chunks checked as `files_done` of `files_total`.
A table replaced during the check, by SWAP TABLES or by DROP and CREATE, stops it with INTERNAL.
To repair damaged chunks, see [Backup and restore](../BACKUP.md#repair-damaged-chunks).

## Checks

```text
CREATE TABLE units (hp i16 CHECK (hp >= 0), max_hp i16 NULL) CHECK hp_max (hp <= max_hp)
ALTER TABLE units ADD CHECK (hp < 10000)
ALTER TABLE units DROP CHECK hp_max
```

A check refuses a block only when its condition is false: NULL (unknown) passes, as in SQL, unlike WHERE; write `hp IS NOT NULL` or use DROP NULL to refuse NULL.
It reads the block's columns and its position (`pos_x`, `pos_y`, `pos_z`); parameters, chunk columns, NOW() and EXISTS are refused.
An unnamed check is named `column_check` after its column, or after the first column it reads (`check` when it reads none), with `_2`, `_3` and so on when that name is taken.

Every write that leaves a block present checks it as written: SET BLOCK with the columns it keeps and a new block's defaults, IF VERSION and IF ABSENT writes, SET CHUNK whole or with COLUMNS for every present block of the result, and MIGRATE.
In a transaction, a SET BLOCK or SET CHUNK that fails a check is refused at the statement, and COMMIT checks again every block it changes.
DELETE always passes; a check that cannot be evaluated, such as one dividing by zero, refuses the write with INVALID_ARGUMENT or OUT_OF_RANGE naming the check and the block.
A table without checks evaluates nothing when it is written.
A DEFAULT that fails a check is accepted by the schema change and refused only at the first write that gives a new block that DEFAULT.

ADD CHECK evaluates every stored block as DROP NULL checks values, and refuses with CHECK_FAILED for the first block that fails it or cannot evaluate it.
While it runs, writes must pass the new check too; a restart or RECOVER TABLE drops an interrupted ADD CHECK.
ADD CHECK and DROP CHECK each publish a schema version, and every version keeps the checks it had.
RENAME COLUMN renames the column in the checks too.
DROP COLUMN and ALTER COLUMN TYPE ... USING refuse a column a check reads; a type change without USING keeps the checks when they still type-check.
ADD COLUMN takes no CHECK: add the column, then ADD CHECK.

## Limits

Each column domain permits at most 1024 columns and 65535 fixed-width value bits per row. A table needs at least one fixed-width block column.
A table has at most 64 checks; a check's condition has at most 16384 bytes and the limits of a WHERE condition.
Text and bytes maxima range from 1 through 16777216 bytes.
The variable-value budget counts 12 bytes plus payload for each stored text or bytes value in either domain. NULL and a nonnullable empty value add nothing to that budget.
The var_max_chunk_bytes option ranges from 13 through 67108864 bytes.
After reducing this limit, existing oversized chunks can still shrink.
There is no configured table-count limit; storage and memory still bound the count.
Each active chunk dimension is 1 through 4096 blocks; their product is at most 1048576 blocks.

Large-chunk dimensions are 1 through 1000000 chunks.
Fixed chunk payload is at most 67108864 bytes, including nullable-column validity bits.
See [Server flags](../SERVER_FLAGS.md#table-geometry).

## Feature activation

`SHOW STATUS` requires MONITOR or ADMIN on `*` and reports recorded directory and table features, plus the roles and epochs of tables it can inspect.
`tables` lists the tables whose features can be read; a table's `state` is `ok`, `fenced` with the fence reason, or `frozen`.
A `frozen` table is fenced and has a slot that is not lost: its store failed closed after a durability failure, so its slots' durable `revision` stays until RECOVER TABLE or a restart; its `reason` says so and names the fence reason.
`fenced` lists, with the fence reason, the fenced tables whose features cannot be read: those whose store is not open or whose feed cleanup failed.
Its protected snapshot refuses unhealthy serving state instead of guessing whether activation completed.
`ENABLE FEATURE 'name'` requires ADMIN on `*` and returns OK for an already enabled feature.

New directories enable `feed_slots`, `migrations`, `table_lineage`, `slot_filters`, `feature_activation`, `chunk_model`, `commit_groups`, `catalog_revision`, `messages`, `slot_partitions`, and `write_tags`.
`commit_groups` installs the INACTIVE [commit owner](../STORAGE_FORMAT.md#commit-group-owner). [Transactions](TRANSACTION_STATEMENTS.md) can read several tables and commit writes to one.
`catalog_revision` keeps the [catalog revision](FEED.md#watch-catalog) across restarts from the next start after it is enabled.
A directory keeps its recorded bits; ENABLE FEATURE adds them and refuses any other feature while the directory lacks `feature_activation`.
Starting a writer with WAL archiving also enables the directory's `wal_archive` bit.
`secondary_indexes` activation records a directory bit even before a table has an index. A table carries the bit while it has one or more indexes.
Activation validates every table before recording its durable decision, then updates only that feature's registered owners.
A fenced table refuses activation with its fenced message until RECOVER TABLE.
An incomplete published activation fences serving until writer startup completes recovery.

| Error | Meaning |
|---|---|
| INVALID_ARGUMENT reason=unknown_feature | The feature name is not registered. |
| INVALID_ARGUMENT reason=feature_required | Enable the prerequisite named by `feature` first. |
| INVALID_ARGUMENT reason=feature_disabled | The command needs explicit activation of the named feature. |
| OUTCOME_UNKNOWN stage=feature_activation | Publication may have happened; restart to finish recovery. |
