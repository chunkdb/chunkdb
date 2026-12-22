# Errors and URIs

PROTOCOL, AUTH_REQUIRED and AUTH_FAILED describe greeting/authentication failures.
`AUTH_REQUIRED reason=user_dropped` answers a statement on a connection whose user was dropped, and the connection closes.
UNKNOWN_COMMAND identifies an unavailable statement.
SYNTAX, INVALID_ARGUMENT and OUT_OF_RANGE describe parsing, validation and response/ledger limits.
INVALID_ARGUMENT also refuses a statement the server configuration rules out, such as a write on a server started with `--read-only`.
Managed members return `reason=not_leader`, `stale_term` or `no_quorum` for a leadership refusal. An unresolved membership write returns `OUTCOME_UNKNOWN stage=replication_membership`, and an unresolved data write `stage=replication_quorum`, which needs no writer recovery. [Replication group errors](replication-group.md#membership-writes) and [synchronous writes](replication-group.md#synchronous-writes)
RESTORE TABLE returns INVALID_ARGUMENT naming the requested backup if its path under `--backup-dir` is missing.
DROP TABLE returns INTERNAL if the file system refuses to move the table directory.
PERMISSION_DENIED includes `right` and `table`. The decoded `right` names the required grant, such as `WRITE` or `MANAGES USERS`. Alternatives use ` or `. Combined requirements use ` and ` with parentheses for grouping.
`table` gives the table name, `*` for a wildcard grant, or an empty value when the check has no specific table scope. `MIGRATION ACCESS` refers to the permissions for a recorded migration and carries an empty `table` to keep its targets private.
RESTORE TABLE can report `right=MANAGES USERS or ADMIN on * or (BACKUP and ADMIN on table)` with the destination name in `table`. In that expression, `on table` refers to the named destination. If the user has BACKUP and lacks ADMIN on the destination, the reply gives `right=ADMIN` and the destination name.
NO_TABLE also hides tables on which a user has no rights.

TABLE_EXISTS, VERSION_MISMATCH, CONDITION_FAILED and SCHEMA_MISMATCH leave rejected operations unapplied.
Errors contain a code, structured keys, and optional diagnostic text.
Keys precede text; percent escapes encode whitespace, `%`, `=`, and non-ASCII bytes in values.
Every error includes `reason`; additional keys identify versions, options, publication stages, or retry delays.
Clients classify errors by code and structured keys and preserve unknown keys.

| Retry class | Codes | Action |
| --- | --- | --- |
| backoff | BUSY, DISK_FULL, RATE_LIMITED | Wait for capacity or free space. Honor `retry_after_ms` when present. |
| reread | CONDITION_FAILED, SCHEMA_MISMATCH, VERSION_MISMATCH | Refresh the relevant rows, version or schema before retrying. |
| rerun | CONFLICT | Restart the whole transaction. |
| unknown_outcome | OUTCOME_UNKNOWN | Inspect recovery state; never retry automatically. A request with an [ID](request-ids.md) can be repeated once the writer has recovered. |
| fatal | All other and unknown codes | Correct the request or resolve the reported condition. |

CHECK_FAILED includes `check`, the CHECK constraint a write or ADD CHECK found false; nothing changes.

`BUSY reason=large_chunk_cache_full` means a new large-chunk cache container could not fit in the shared pool; the request applied no mutation.

VERSION_MISMATCH, CONDITION_FAILED and SCHEMA_MISMATCH include `current`, the chunk or schema version; schema rejection also includes `actual` and `table`.
RATE_LIMITED authentication bans include remaining `retry_after_ms`.
Per-user admission refusals also return RATE_LIMITED with `retry_after_ms`, using `reason=max_connections` for login and `reason=statements_per_sec` for statement admission.
If the server cannot allocate space for a user's statement history, it returns `BUSY reason=user_admission_memory` before executing the statement.

OUTCOME_UNKNOWN includes `stage` and requires writer recovery before retrying ([durability](../DURABILITY_CONTRACT.md)).
An unknown barrier outcome during FLUSH WAL, SWAP TABLES or ALTER TABLE ... RENAME TO includes the affected `table`.
A failed barrier sync reports `stage=barrier_sync`. A failed WAL append repair reports `stage=wal_append_repair`.

INTERNAL reports other operational failures without exposing internal diagnostics.

```text
-ERR SCHEMA_MISMATCH current=2 actual=1 table=world reason=schema_mismatch the chunk was encoded for schema version 1; use DESCRIBE world and encode the chunk again with the current columns
```

See [client URIs](client-uris.md), [connection-closing replies](connection-closing-replies.md) and [disk-full replies](disk-full.md).
