# Secondary indexes in the protocol

The `secondary_indexes` feature advertises [CREATE INDEX and DROP INDEX](../reference/tables/secondary-indexes.md#secondary-indexes) for fixed-width block columns.
An administrator with ADMIN on `*` enables the directory feature before CREATE INDEX. When disabled, the reply is INVALID_ARGUMENT with `reason=feature_disabled` and `feature=secondary_indexes`.
RESTORE TABLE of an indexed backup requires a single-writer destination. An incompatible writer mode returns INVALID_ARGUMENT before publication.
Indexed mutations keep their normal write replies and durability modes. Large mutations can use temporary index files before the write decision.

An indexed table also returns `indexes`, an array of maps with bulk strings `name` and `column`, null `prefix`, and bulk string `state` equal to `ready`.
In WATCH CATALOG both index statements produce a table event with `action=alter` and the updated DESCRIBE map without `revision`.
When the server cannot confirm the table manifest replacement is durable, index DDL returns `OUTCOME_UNKNOWN stage=index_manifest`. The catalog revision remains unsettled and the table needs recovery.
A durable definition followed by a reopen failure returns INTERNAL with `reason=index_ddl_committed`. Indexed mutations return INTERNAL with `reason=index_recovery_required` after an index layer fails closed. In both cases RECOVER TABLE reopens the table.
