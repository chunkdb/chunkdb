# Table statement syntax and replies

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
CREATE INDEX [IF NOT EXISTS] name ON table (column [PREFIX n])
DROP INDEX [IF EXISTS] name ON table
RECOVER TABLE table
CHECK TABLE table [CHUNK cx cy [cz] | AREA cx0 cy0 [cz0] TO cx1 cy1 [cz1] | AREA AROUND cx cy [cz] RADIUS r]
SWAP TABLES table, table
SHOW TABLES
DESCRIBE table
SHOW STATUS
SHOW APPLIED CATALOG
ENABLE FEATURE (name | 'name')
PROMOTE TABLE name
```

## Arguments

- CQL table names match `[a-z][a-z0-9_]*` and are at most 64 bytes. See the reserved names below.
- For index key types and prefix lengths, see [Secondary indexes](secondary-indexes.md).
- `column`: `[a-z_][a-z0-9_]*`, at most 63 bytes.
- `NULL`: the column accepts a missing value, distinct from an absent block.
- `REQUIRED`: SET BLOCK must supply a REQUIRED block column when creating a block, even if it has a default. The first write to a chunk must supply a REQUIRED chunk column only if it has no default. NULL and REQUIRED are mutually exclusive.
- `DEFAULT`: the value used when a column may be omitted while creating a block or initializing a chunk.
- `DEFAULT COMMIT_TIME` stamps a non-nullable `u64` block column in Unix milliseconds on insert or change. An explicitly changed value takes precedence. See [Commit time](commit-time.md#commit-time).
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
- `CHECK`: a [condition](../../cql/conditions.md#conditions) every present block must not make false; `name` follows the `column` rules.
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
CREATE TABLE, ALTER TABLE ... RENAME TO and RESTORE TABLE also refuse the name `catalog`, which [WATCH CATALOG](../feed/watch-catalog.md#watch-catalog) reserves; a table of that name made before keeps working but cannot be watched.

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
  Table states are `ok`, `fenced`, and `frozen`. The last state means a fence stopped the slot frontier. The separate `fenced` array lists tables whose feature metadata is unavailable.
  With `--archive-dir` or `--archive-command`, SHOW STATUS includes `archive` with `mode` (`dir` or `command`), `last_seal_ms` (the last seal's capture time), `error` (null after a successful pass), `staged_bytes` (bytes waiting to ship), and `tables` (maps with `name`, seal `revision` and `time_bound_ms`). A positive time bound certifies WAL commit times strictly below it. Zero means the seal certifies only the revision.

  The final `applied_catalog` field is the saved [APPLY CATALOG](../feed/apply.md#apply-catalog) position or null.
- SHOW APPLIED CATALOG requires REPLICATION and returns the saved `{epoch, revision}` on the exclusive writer. It returns null before the first apply and on read-only or shared servers.
- PROMOTE TABLE returns `table`, the new `epoch`, the previous `parent_epoch`, and the `fork_revision` through which the follower had applied.

The `version` field describes the schema; `revision` describes the completed commit frontier within `epoch`.
The frontier can include terminal gaps from abandoned reservations and recovery.
Read-only servers return null for revision because they cannot establish the writer's completed frontier.
DESCRIBE of a fenced table with available metadata also returns null for revision.
The `dims` field is 2 or 3 and determines coordinate and geometry tuple lengths.
The `chunk_columns` list uses the same column-description maps as `columns`.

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
See [Server flags](../../SERVER_FLAGS.md#table-geometry).

[Table reference index](../TABLES.md)
