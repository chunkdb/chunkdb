# Errors

A conflicting COMMIT closes the transaction. If an earlier statement conflicts, clear the aborted transaction with ROLLBACK before retrying. The CLI shell does this automatically.

| Error | When | What to do |
| --- | --- | --- |
| CONFLICT reason=chunk_changed | A COMMIT with writes finds a block that differs from its snapshot, or a newer revision of a chunk the transaction depends on as a whole. | Retry from BEGIN. |
| CONFLICT reason=duration | The transaction is older than `--txn-max-duration-ms`. The next statement reports it, including PING, DESCRIBE and COMMIT. A request with an ID also gets it after waiting that long for the running request with the same ID. | Shorten the transaction. Repeat a request with an ID unchanged. |
| CONFLICT reason=history_limit | Earlier chunk states exceed the history budget. | Retry promptly. |
| CONFLICT reason=range_frozen | The [range](../tables/range-statements.md#transactions) of the transaction is being handed over at COMMIT. | Retry from BEGIN. |
| CONFLICT reason=range_moved | The [range](../tables/range-statements.md#transactions) of the transaction went to another group. | Run it again at the new owner. |
| CONFLICT reason=snapshot_busy | The table was busy or its revision advanced during capture. | Retry from BEGIN. |
| CONFLICT reason=table_changed | The table is not in the snapshot, or it has been dropped, renamed, swapped or altered since. | Refresh the schema and retry. |
| CHECK_FAILED check=... | A block the transaction wrote fails a CHECK constraint. A statement leaves the transaction open, COMMIT ends it. | Correct the values. |
| DISK_FULL | COMMIT finds too little disk space or a table at its `max_disk_bytes`. Nothing was written. See [Disk-full replies](../../protocol/disk-full.md). | Free space, then retry from BEGIN. |
| INTERNAL reason=transaction_recovery | COMMIT writes several tables, or a write or COMMIT has a new ID, while an earlier such commit has an unknown outcome. Nothing was written. | Restart the writer, then retry. |
| INVALID_ARGUMENT | The statement does not run in this kind of transaction, uses IF VERSION, IF ABSENT or NOW() in a write, returns NEW of a DEFAULT COMMIT_TIME column, or publishes a second message. | Correct the statement. |
| INVALID_ARGUMENT | The transaction exceeds a chunk-count or memory limit. | Reduce the transaction, or try again when there is memory. |
| INVALID_ARGUMENT | BEGIN while a transaction is open, COMMIT without one, or BEGIN on a server started with `--read-only`. | End the open transaction, or use a writable server. |
| INVALID_ARGUMENT reason=feature_disabled feature=commit_groups | COMMIT writes several tables, or a write or COMMIT has a new ID, and the directory lacks the feature. | Run `ENABLE FEATURE 'commit_groups'`. |
| INVALID_ARGUMENT reason=follower | A write names a follower table. | Write to the primary table. |
| INVALID_ARGUMENT reason=id_reused | The ID names an earlier commit with other statements, parameters or tag. | Use a new ID for a new request, and repeat a request exactly. |
| INVALID_ARGUMENT reason=id_transcript | COMMIT cannot compare a transaction with an ID, because one of its statements was refused before it ran, for example by a rate limit. Nothing was written. | Repeat the whole transaction with the same ID. |
| INVALID_ARGUMENT reason=id_result_too_large | The result of the commit does not fit `--request-id-max-bytes`. Nothing was written. | Raise the bound or write fewer tables. |
| INVALID_ARGUMENT reason=transaction_recovery | RECOVER TABLE or DROP TABLE names a table whose multi-table COMMIT, or commit with an ID, has an unknown outcome. | Restart the writer, then retry. |
| NO_TABLE | The table does not exist, or you have no right on it. | Check the name and your rights. |
| OUTCOME_UNKNOWN stage=transaction_commit_sync | COMMIT could not confirm that its decision is durable. The affected tables refuse later writes. | Restart the writer. RECOVER TABLE is enough after a one-table COMMIT without an ID. Then check whether the transaction applied, or repeat it with the same ID. |
| PERMISSION_DENIED reason=permission_denied | You lack the right named by `right` on `table`. COMMIT checks WRITE again. | Request access or ROLLBACK. |

[Transaction reference index](../TRANSACTION_STATEMENTS.md)
