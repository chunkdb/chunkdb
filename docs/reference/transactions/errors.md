# Errors

| Error | When | What to do |
| --- | --- | --- |
| CONFLICT reason=chunk_changed | A COMMIT with writes finds a block that differs from its snapshot or a newer revision for a whole-chunk dependency on a participating table. | ROLLBACK, then retry from BEGIN. |
| CONFLICT reason=duration | Duration from BEGIN exceeds the configured limit. After capture, the next executable statement past the limit reports it, including PING and DESCRIBE. HELLO does not run the transaction. SHOW CONNECTIONS, CANCEL and KILL CONNECTION return their own reply even if they end an expired transaction. The statement after them reports the conflict. | ROLLBACK and shorten the transaction. |
| CONFLICT reason=history_limit | Earlier chunk states exceed the history budget. | ROLLBACK and retry promptly. |
| CONFLICT reason=snapshot_busy | The table was busy or its revision advanced during capture. | ROLLBACK, then retry from BEGIN. |
| CONFLICT reason=table_changed | A statement tries to use a table absent from the snapshot or a table that has since been replaced or reopened. COMMIT also checks the tables you used. | ROLLBACK, refresh schema, and retry. |
| INVALID_ARGUMENT | Snapshot bookkeeping exceeds the per-transaction or server-wide byte limit. | Check the configured limits or try again when there is capacity. |
| INVALID_ARGUMENT | You run BEGIN on a server started with `--read-only`. | Run the transaction on a server started without `--read-only`. |
| INVALID_ARGUMENT | You try to write to a second table. | Stage writes in one table per transaction. |
| INVALID_ARGUMENT | You use a prohibited statement, IF VERSION, IF ABSENT, NOW() in a write, or exceed write/read limits. | Correct the statement or reduce the transaction. |
| INVALID_ARGUMENT | You write inside a READ ONLY transaction, or run SCAN CHUNKS SINCE inside a transaction. | COMMIT or ROLLBACK first. |
| OUTCOME_UNKNOWN stage=transaction_commit_sync | COMMIT made its decision visible and could not confirm its durability. The table refuses later writes, including writers waiting on changed chunks. | Run RECOVER TABLE or restart the writer, then check whether the transaction applied before retrying. |
| PERMISSION_DENIED | You lose a required right; COMMIT checks WRITE again. | Request access or ROLLBACK. |

[Transaction reference index](../TRANSACTION_STATEMENTS.md)
