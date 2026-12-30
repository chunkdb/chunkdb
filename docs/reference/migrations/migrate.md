# Migration statements

## Syntax

```text
MIGRATE 'name' statement [; statement ...]
SHOW MIGRATIONS
```

## Arguments

- `name`: quoted `[a-z_][a-z0-9_]*`, from 1 through 63 bytes.
- `statement` can be CREATE TABLE, ALTER TABLE, DROP TABLE, GRANT, REVOKE, CREATE SLOT or DROP SLOT. The inner syntax excludes parameters and ALTER TABLE ... RENAME TO. Follower creation uses standalone CREATE TABLE. Use standalone CREATE SLOT for a PARTITIONS clause.
- Separate up to 64 statements with `;` to apply them as one migration. See [Steps](#steps).
- Conditional IF NOT EXISTS and IF EXISTS forms are supported inside a migration. Use standalone CREATE SLOT or DROP SLOT for an IF EPOCH clause.

## Returns

- A new name returns `applied`, including when all steps do nothing.
- The same name and statement text return `skipped` and leave the original record intact.
- SHOW MIGRATIONS lists completed units within your rights in application order. Each map contains `name`, `applied_ms`, `user`, `statement`, `outcome` (`applied`), and `steps` (the ordered step text, including for a single step), in that order. `applied_ms` is Unix milliseconds. Under SCRAM, `user` is null without MANAGES USERS. A migration applied under `--auth none` records an empty user name.

## Notes

Migration names are shared by all tables and users; give each application's names a distinct prefix.
To see a record, you need ADMIN on every table named by a table or slot step and MANAGES USERS if any step grants or revokes rights.
A record whose statement this server cannot parse has `steps` set to null and is within your rights only with ADMIN on `*`.
Records name tables by name: after a table is dropped and created again, its earlier records belong to whoever administers the new table.

After checking rights, the server returns `skipped` for identical text and `MIGRATION_MISMATCH` for different text under the same name.

A name recorded outside your rights returns PERMISSION_DENIED whatever statement you submit, without its statement.
With `--auth none`, every record is within your rights.
Keyword case and internal whitespace remain part of the statement identity.
Separating and trailing spaces or tabs are removed.

Concurrent requests for the same name wait, then compare text.
A narrowing ALTER COLUMN ... TYPE, ALTER COLUMN ... DROP NULL and ADD CHECK check stored values while statements on other tables keep running; BACKUP, ENABLE FEATURE and SHOW STATUS started during the check wait for it.
During the check, writes to that column must fit the new type, for DROP NULL must not leave it NULL, and for ADD CHECK must pass the new check.
A refused narrowing records nothing in the ledger and removes its narrowing again; if that removal fails, the table is fenced until RECOVER TABLE or a restart.
Completed records survive restart, backup, and restore together with their changes.
A migration with an unknown outcome fences every table, because its decision can include the ledger, users and the root manifest.
A table out of service after an ordinary failure fences only that table; a new migration naming it is refused until RECOVER TABLE recovers it, while an applied name still answers skipped.

Use ADMIN on `*` to replay migrations that drop tables. Dropping a table removes its table-specific grants.

See [Users and rights](../../USERS.md#rights) and [Backup and restore](../../BACKUP.md).

## Steps

The steps apply in order as one unit, with one record even when several tables change.
For example, given existing tables `terrain` and `objects`, the following migration adds both columns or neither.

```cql
MIGRATE 'world_labels' ALTER TABLE terrain ADD COLUMN label text(16) NULL; ALTER TABLE objects ADD COLUMN label text(16) NULL
```

A failure before the decision is published leaves every step unapplied and records nothing.
For several tables the writer prepares every table before recording one decision in the migration ledger. If the decision survives a crash, restarting the writer finishes all changes before serving the tables or listing the unit.
Each step sees earlier changes to its table, even with steps on other tables in between. A later step can name a column an earlier step added, and IF NOT EXISTS and IF EXISTS test that state.
A step that sets `durability_mode` to `relaxed` on an existing table with `shared_durability_log` returns `INVALID_ARGUMENT` before publication. If the unit creates the table, its final `durability_mode` determines whether it is eligible for the server's shared-log default. [Feature activation](../tables/feature-activation.md)
Each step needs its own rights. SHOW MIGRATIONS includes the whole record only when every step is within your rights.
`statement` keeps the full text used to compare retries. Each entry in `steps` omits spaces and tabs around that step and preserves the original text inside it, including any quoted semicolon.
When a migration includes table or slot steps, each GRANT or REVOKE must name a table targeted by one of those steps.
A migration of only GRANT and REVOKE steps uses the same grant target in every step, either a table name, a prefix followed by `*`, or `*`.
DROP TABLE runs as a migration of its own. CREATE TABLE can be only the first step. With IF NOT EXISTS and an existing table, later steps on that name use the existing table.
ADD CHECK, DROP NULL and a narrowing ALTER COLUMN ... TYPE without USING check stored values, so they can be only the first step; CREATE SLOT and DROP SLOT on a table the same migration creates go in a later migration.
A migration waits for running statements on every table named by a table or slot step, even when every step's condition already holds.

Block and chunk writes and unknown commands receive `SYNTAX` with the step number during parsing. These refusals leave the data, metadata, and migration listing unchanged.

## In a replication group

In a [group with synchronous writes](../server/replication-group.md#take-writes-with-a-quorum) the leader takes MIGRATE. Every member applies all steps or none, and SHOW MIGRATIONS works on all of them.

- After `OUTCOME_UNKNOWN stage=replication_quorum` repeat the same statement on the current leader. It returns `skipped` if the group has the migration, and applies it otherwise.
- During a check of stored values the checked table takes no statements. Other tables go on, also those that later steps change.
- Tables that a migration leaves as they were do not wait for the other members.
- The definitions, slots and users that one migration changes have at most 20 MiB together. A larger migration receives `INVALID_ARGUMENT reason=entry_too_large` and changes nothing. Split it.
- If a member cannot finish a migration that the group has, that member stops serving. Its restart finishes the migration.

## Limits

The migration ledger holds at most 16384 records and 16777216 bytes. A recorded statement is at most 65536 bytes, subject to the request-line limit.
Migrations that change grants accept users images up to the 64 MiB users file limit.
Existing names remain retryable when the ledger is full.
Migrations require the server's data-directory writer lock.

MIGRATE requires the `migrations` feature, which new directories have; see [Feature activation](../tables/feature-activation.md#feature-activation).

[Migration reference index](../MIGRATIONS.md)
