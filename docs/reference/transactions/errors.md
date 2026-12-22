# Errors

A conflicting COMMIT closes the transaction. If an earlier statement conflicts, clear the aborted transaction with ROLLBACK before retrying. The CLI shell does this automatically.

| Error | When | What to do |
| --- | --- | --- |
| CONFLICT reason=chunk_changed | A COMMIT with writes finds a block that differs from its snapshot or a newer revision for a whole-chunk dependency on a participating table. | Retry from BEGIN. |
| CONFLICT reason=duration | Duration from BEGIN exceeds the configured limit. After capture, the next executable statement past the limit reports it, including PING and DESCRIBE. HELLO does not run the transaction. SHOW CONNECTIONS, CANCEL and KILL CONNECTION return their own reply even if they end an expired transaction. The statement after them reports the conflict. | Shorten the transaction. |
| CONFLICT reason=history_limit | Earlier chunk states exceed the history budget. | Retry promptly. |
| CONFLICT reason=snapshot_busy | The table was busy or its revision advanced during capture. | Retry from BEGIN. |
| CONFLICT reason=table_changed | A statement tries to use a table absent from the snapshot or a table that has since been replaced or reopened. COMMIT also checks the tables you used. | Refresh the schema and retry. |
| INVALID_ARGUMENT | Snapshot bookkeeping exceeds the per-transaction or server-wide byte limit. | Check the configured limits or try again when there is capacity. |
| INVALID_ARGUMENT | You run BEGIN on a server started with `--read-only`. | Run the transaction on a server started without `--read-only`. |
| INVALID_ARGUMENT reason=archive_enabled | A multi-table write COMMIT would span independently sealed archives, or a write or BEGIN has a new ID. | Use one write table per transaction and no ID while WAL archiving is on. |
| INVALID_ARGUMENT reason=id_reused | The ID names an earlier commit with other statements, parameters or tag. | Use a new ID for a new request, and repeat a request exactly. |
| INVALID_ARGUMENT reason=id_transcript | COMMIT cannot compare a transaction with an ID, because one of its statements was refused before it ran, for example by a rate limit. Nothing was written. | Repeat the whole transaction with the same ID. |
| INVALID_ARGUMENT reason=id_result_too_large | The result of the commit does not fit `--request-id-max-bytes`. | Raise the bound or write fewer tables. |
| INVALID_ARGUMENT reason=transaction_recovery | RECOVER TABLE or DROP TABLE targets a table whose multi-table COMMIT left an unsettled decision. | Restart the writer, then retry. |
| INVALID_ARGUMENT | You use a prohibited statement, IF VERSION, IF ABSENT, NOW() in a write, or exceed write/read limits. | Correct the statement or reduce the transaction. |
| INVALID_ARGUMENT | You write inside a READ ONLY transaction, or run SCAN CHUNKS SINCE inside a transaction. | COMMIT or ROLLBACK first. |
| OUTCOME_UNKNOWN stage=transaction_commit_sync | COMMIT made its decision visible and could not confirm its durability. Affected tables refuse later writes. | Restart the writer for a multi-table decision or a commit with an ID. A single-table decision without an ID can also use RECOVER TABLE. Check whether the transaction applied before retrying, or repeat it with the same ID. |
| PERMISSION_DENIED | You lose a required right; COMMIT checks WRITE again. | Request access or ROLLBACK. |

[Transaction reference index](../TRANSACTION_STATEMENTS.md)
