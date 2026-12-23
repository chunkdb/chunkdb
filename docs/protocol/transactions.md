# Transaction protocol

The [transaction statements](../reference/transactions/transaction-statements.md) run on one connection. The HELLO feature `read_only_transactions` permits BEGIN READ ONLY and SCAN CHUNKS inside it. The feature `request_ids` permits [BEGIN ID and SHOW COMMIT](request-ids.md).

`limits.txn_max_written_chunks` and `limits.txn_max_read_chunks` are the configured chunk-count limits. Both count distinct pairs of table and chunk coordinates across the transaction. BEGIN READ ONLY has no read limit.

## COMMIT replies

| Transaction | RESP3 reply |
| --- | --- |
| No change to publish. With BEGIN ID: no write staged | Null |
| Writes in one table | The table revision as an integer |
| Writes in several tables, or writes after BEGIN ID | A map with `txn` and `versions` |

| Key | RESP3 value |
| --- | --- |
| `txn` | Positive integer identifying the commit in this data directory |
| `versions` | Map from written table names to integer revisions, with null for an unchanged table |

For example, `{"txn": 7, "versions": {"terrain": 42, "entities": 15}}` shows the decoded result of one commit. Revisions are local to each table. A table that was only read has no entry. Map ordering is unspecified.

`txn` values grow and can have gaps. SHOW STATUS reports the latest one as `txn` after the first such commit. Do not use `txn` in IF VERSION or as a request ID. A full restore starts a new counter, unless the backup holds [request IDs](request-ids.md), which continue the source counter.

[Change, chunks and replication pushes](watch-and-durable-slots.md) of a transaction that wrote several tables carry the same `txn` and list its changed tables. One transaction changes at most 512 tables.

Writing several tables, or any table after BEGIN ID, needs the `commit_groups` feature. Without it COMMIT returns `INVALID_ARGUMENT reason=feature_disabled feature=commit_groups`. While WAL archiving is on, COMMIT after BEGIN ID returns `INVALID_ARGUMENT reason=archive_enabled`.

## Conflicts and unknown outcomes

A conflict on a statement aborts the transaction. Every later statement repeats the error until ROLLBACK, which returns OK, or COMMIT, which returns the error and closes the transaction. SHOW CONNECTIONS, CANCEL and KILL CONNECTION keep their own replies. A COMMIT that conflicts has already closed the transaction.

COMMIT after the transaction's lifetime returns `CONFLICT reason=duration`, also when waiting for chunk locks or other commits used the time up. With BEGIN ID it first looks for the result of an earlier commit with that ID, and an expired COMMIT leaves the ID free for a retry.

If COMMIT of several tables or with an ID reports `OUTCOME_UNKNOWN stage=transaction_commit_sync`, restart the writer before retrying. Until then RECOVER TABLE and DROP TABLE on an affected table return `INVALID_ARGUMENT reason=transaction_recovery`, and other commits of several tables or with a new ID return `INTERNAL reason=transaction_recovery`.

[Transaction errors](../reference/transactions/errors.md#errors) lists every reason. [Transaction inputs](../durability/transaction-inputs.md) describes the durability of the values a transaction read.
