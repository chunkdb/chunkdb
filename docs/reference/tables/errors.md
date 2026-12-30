# Errors

| Error | When | What to do |
| --- | --- | --- |
| CHECK_FAILED | A write leaves a block for which a check is false, or ADD CHECK finds a stored one: `block (x, y) fails CHECK name (condition)`, with `check=name`. | Change the values, or drop the check. |
| CONFLICT reason=table_changed | An active transaction sees that its table changed. | Refresh the schema and retry from BEGIN. |
| DISK_FULL | CREATE TABLE finds less free space than `--min-free-disk-bytes`. CREATE INDEX and PROMOTE TABLE also check the table's `max_disk_bytes`. | See [Disk-full replies](../../protocol/disk-full.md). |
| INTERNAL | A migration with an unknown outcome fences every table. | Restart the server; see [Migrations](../migrations/errors.md#errors). |
| INTERNAL | A swap on Windows, or in a replication group whose file system has no directory exchange, could not finish and both names are fenced. | Run RECOVER TABLE for both names, or restart the writer. In a replication group restart the member. |
| INTERNAL | The file system on Linux or macOS refuses an atomic directory exchange. A replication group with synchronous writes swaps without one. | Run the swap on a file system that supports directory exchange. |
| INTERNAL | The file system refuses to move a directory during DROP TABLE. | Check the server log for the file system error. |
| INTERNAL | The table is fenced: `table 'name' is fenced: reason; run RECOVER TABLE name`. | Run RECOVER TABLE. |
| INVALID_ARGUMENT | `expire_column` names no `u64` column, or DROP COLUMN, a type change or a narrowing would leave it without one. | Set `expire_column = NULL` first. |
| INVALID_ARGUMENT | A parsed check names an unknown column or uses chunk columns, NOW() or EXISTS. DROP COLUMN or ALTER COLUMN TYPE ... USING names a column a check reads. | Correct the condition, or drop the check first. |
| INVALID_ARGUMENT | A name, type, default, conversion, or option is invalid, or RECOVER TABLE names a table that is not fenced. | Correct the reported argument. |
| INVALID_ARGUMENT | An ALTER COLUMN change leaves the column as it is, or makes it both NULL and REQUIRED. | Drop the other attribute first. |
| INVALID_ARGUMENT | DEFAULT COMMIT_TIME names a column that is not `u64` or is NULL, a chunk column, or a type change of such a column. | Use a `u64` column, or DROP DEFAULT before the type change. |
| INVALID_ARGUMENT | DROP NULL finds a NULL: `column c cannot drop NULL: block (x, y) holds NULL`. | Set a value in that block, then run DROP NULL again. |
| INVALID_ARGUMENT | RECOVER TABLE finds stored options that differ from the server's option flags. | Restart the server without those flags, or with the stored values. |
| INVALID_ARGUMENT | SWAP TABLES names one table twice, or RENAME TO gives the name the table has. | Name two different tables. |
| INVALID_ARGUMENT | You run CREATE TABLE, ALTER TABLE, DROP TABLE, RECOVER TABLE, CHECK TABLE, SWAP TABLES, ENABLE FEATURE, CREATE INDEX, DROP INDEX or PROMOTE TABLE on a server started with `--read-only`. | Run it on a server started without `--read-only`, or use `chunkdb_verify`. |
| INVALID_ARGUMENT `reason=epoch_in_use` | CREATE TABLE ... WITH follower names the epoch of a table of this server. | Create the follower on another server. |
| INVALID_ARGUMENT `reason=feature_disabled feature=feed_slots` | CREATE TABLE ... WITH follower requires the `feed_slots` table feature. | Run `ENABLE FEATURE 'feed_slots'`. |
| INVALID_ARGUMENT `reason=follower` | A write, a column or check change, COMPACT TOMBSTONES, CREATE SLOT, or a migration that alters the follower or creates a slot on it. | Change the primary and apply its data changes through [APPLY](../feed/apply.md#apply). |
| INVALID_ARGUMENT `reason=not_follower` | PROMOTE TABLE names a writable table. | Check the role and epoch in SHOW STATUS. |
| INVALID_ARGUMENT `reason=transaction_recovery` | RECOVER TABLE or DROP TABLE names a table whose cross-table COMMIT is not settled. | Restart the server. |
| NO_TABLE | A table is absent or inaccessible. | Check its name and rights. |
| OUTCOME_UNKNOWN `stage=table_promotion` | Promotion publication requires recovery or the durable successor could not open. | Run RECOVER TABLE or restart the writer, then check the role and epoch. |
| PERMISSION_DENIED | You lack ADMIN on the table, on both tables for SWAP, or for CREATE and RENAME TO on the new name, a matching prefix, or all tables; CHECK TABLE also accepts MONITOR. | Request access. |
| SYNTAX | A CHECK expression fails to parse, includes a parameter or appears on ADD COLUMN or a chunk column. | Use a literal condition on block columns. Add a check separately with ALTER TABLE ... ADD CHECK. |
| TABLE_EXISTS | A table already exists. | Use another name, IF NOT EXISTS, [MIGRATE](../migrations/migrate.md), or DROP TABLE. |
| TABLE_EXISTS | RENAME TO names a table that exists, or a directory under `tables/` that no table of this server uses. | Use another name, or DROP TABLE that table first. |

For the errors of CREATE INDEX and DROP INDEX, see [Secondary indexes](secondary-indexes.md). For those of ENABLE FEATURE, see [Feature activation](feature-activation.md#failures).

[Table reference index](../TABLES.md)
