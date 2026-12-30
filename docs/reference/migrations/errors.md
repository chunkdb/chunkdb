# Errors

| Error | When | What to do |
| --- | --- | --- |
| INTERNAL | SHOW MIGRATIONS requires migration recovery. | Restart the writer. On a server started with `--read-only`, retry first: a running writer may be finishing a migration. |
| INTERNAL | The inner statement names a fenced table. | Run [RECOVER TABLE](../tables/recovery.md), then retry the same name and text. |
| INVALID_ARGUMENT | A grant names a table outside the unit, or grant-only steps name different targets. | Name a table used by a table or slot step, or put grants for each target in a separate migration. |
| INVALID_ARGUMENT | Several steps include DROP TABLE, put CREATE TABLE, ADD CHECK, DROP NULL or a narrowing ALTER COLUMN ... TYPE without USING after the first step, or change slots of a table the same migration creates. | Give those steps migrations of their own. |
| INVALID_ARGUMENT | You run MIGRATE inside a transaction. | End the transaction first. |
| INVALID_ARGUMENT | You run MIGRATE on a server started with `--read-only`. | Run it on a server started without `--read-only`. |
| INVALID_ARGUMENT reason=feature_disabled feature=migrations | The data directory lacks the `migrations` feature. | Run `ENABLE FEATURE 'migrations'`. |
| INVALID_ARGUMENT reason=entry_too_large | In a replication group the changes of one migration exceed 20 MiB. | Split the migration. |
| INVALID_ARGUMENT reason=index_build_in_progress | A replication group builds an index of a table that the migration names. | Wait for CREATE INDEX, or end it with DROP INDEX. |
| INVALID_ARGUMENT reason=not_leader, stale_term or no_quorum | You run MIGRATE on another member than the [serving leader](../../protocol/replication-group.md#synchronous-writes), or the leader has no quorum. | Run it on the leader, or repeat it after a pause. |
| MIGRATION_MISMATCH | A recorded name has different statement text. | Use a new name for the new change. |
| OUTCOME_UNKNOWN stage=migration_completion | Publishing or completing the migration decision failed, so the outcome is unknown. | Restart the writer to recover, then retry the same name and text. |
| OUTCOME_UNKNOWN stage=replication_quorum | The leadership of a replication group ended, or the leader failed, before the reply. | Repeat the same name and text on the current leader. |
| OUT_OF_RANGE | The new record would take the ledger past 16384 records or 16777216 bytes. | Stop adding new migration names. |
| PERMISSION_DENIED | You lack the inner statement's rights, or the name is recorded for a change outside your rights. | Request access, or use another name. |
| SYNTAX | A step uses an unknown or disallowed statement, parameters, IF EPOCH or ALTER TABLE ... RENAME TO, or the step list has a trailing semicolon or more than 64 steps. | Use an allowed statement and put semicolons only between steps. |

A step can also return the errors of its own statement: see [Tables](../tables/errors.md), [Users](../users/errors.md) and [Slots](../feed/errors.md).

[Migration reference index](../MIGRATIONS.md)
