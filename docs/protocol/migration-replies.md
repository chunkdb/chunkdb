# Migration replies

`MIGRATE` returns the simple string `applied` when it completes a new named unit and `skipped` when the same name and statement text are already recorded.
`SHOW MIGRATIONS` returns an array in application order with one map per visible completed unit:

| Key | Type | Value |
|---|---|---|
| `name` | Bulk | The unit's name. |
| `applied_ms` | Integer | The recorded Unix timestamp in milliseconds. |
| `user` | Bulk or null | The applying user, empty with authentication disabled and null without MANAGES USERS. |
| `statement` | Bulk | The full recorded statement text used for identity checks. |
| `outcome` | Bulk | `applied`, the outcome recorded for the unit. |
| `steps` | Array of bulk strings or null | Step text in execution order, with surrounding spaces and tabs removed. Null if the recorded statement cannot be parsed by this server. |

A `skipped` reply leaves the original record unchanged. A caller needs visibility rights for every step to see the unit. See [Migrations](../reference/migrations/migrate.md) for rights and recovery behavior.
Earlier servers return the four keys `name`, `applied_ms`, `user`, and `statement`. Clients that support those servers should accept records with both `outcome` and `steps` absent.

MIGRATION_MISMATCH identifies different text under a recorded migration name.
MIGRATE returns SYNTAX with the step number for data writes and unknown commands inside a unit. Metadata steps that name different tables or grant targets receive INVALID_ARGUMENT. A refused unit executes no steps and adds no SHOW MIGRATIONS row. See [Migrations](../reference/migrations/migrate.md).
