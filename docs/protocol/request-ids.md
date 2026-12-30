# Request IDs

An ID makes a write or a transaction safe to send again after a lost reply: the server applies it once and answers every repeat with the first result.
The HELLO feature `request_ids` permits `ID $n` on SET BLOCK, DELETE BLOCK, every SET CHUNK form and BEGIN, and `SHOW COMMIT $1`.
`ID $n` is the final clause, after any TAG. Use a new random ID for each request, such as a UUID.

```text
SET BLOCK 4 2 IN orders status = 2 ID $1
```

The parameter is 1 to 64 bytes. NULL or an empty ID returns INVALID_ARGUMENT. A longer frame receives `PROTOCOL reason=parameter_frame_limit` and closes the connection.

## Repeat a write

An ID belongs to the name of the user who sent it, and to the exact request: the statement text, its parameter bytes and the effective [tag](write-tags.md#write-tags).
Sending the same request with the same ID again writes nothing and returns the revision of the first commit, even if the chunk has changed or its table was dropped, renamed or swapped since. The user still needs WRITE on the table name in the statement.
A condition such as IF VERSION is checked by the first commit only. A repeat of a write with RETURNING answers the first revision with null `rows`, because the rows are not kept.
The same ID with another request returns `INVALID_ARGUMENT reason=id_reused` and writes nothing.
A repeat that arrives while the first request is running waits for it, at most `--txn-max-duration-ms`, and then returns its result. After that time it returns `CONFLICT reason=duration` and has written nothing itself. Repeat it again to learn the result.
A write that was refused, by a condition for example, leaves its ID free.
A write with an ID that changes no value still commits a new chunk revision.

## Repeat a transaction

BEGIN ID covers the text of BEGIN and every statement up to COMMIT, in order, including statements that failed. PING, SHOW CONNECTIONS, CANCEL and KILL CONNECTION are left out.
Send the whole transaction again. Its statements run in a private view and their replies show current data. COMMIT compares the statements and returns the first result without writing, also when a statement of the repeat reported a conflict or a missing table.
COMMIT of a transaction with an ID returns the [`txn` and `versions` map](transactions.md#commit-replies) for one table as for several. A transaction that stages no write returns null and leaves its ID free.
A write inside a transaction takes no ID of its own. [Area writes, COPY, MOVE and SET CHUNKS](area-writes.md) take none anywhere: run them after BEGIN ID.
If a statement never ran, because of a rate limit, a full budget or a timeout in the queue, COMMIT returns `INVALID_ARGUMENT reason=id_transcript` and writes nothing. Send the whole transaction again with the same ID.

## Look up a result

`SHOW COMMIT $1` returns null for an unknown ID, or a map for a commit of the same user:

| Key | Value |
| --- | --- |
| `txn` | The transaction ID of the commit in this data directory. |
| `versions` | The revision of each written table under its name at the commit, null for an unchanged table. |
| `durability` | `synced`: the commit and its ID survive a crash. |

It needs no table right and does not run inside a transaction. It waits for a running commit with that ID as a repeat does.

[Change, chunks and replication pushes](watch-and-durable-slots.md) carry this `txn` for a transaction that wrote several tables, whether or not it has an ID. The pushes of a one-table commit with an ID have a null `txn`. No push carries the ID itself.

## Durability and limits

A commit with an ID is durable in every durability mode, and its ID is recorded with it: after a crash both are known or neither is. On a standalone server it costs several file syncs, and commits with an ID and multi-table commits of one data directory run one at a time. In a replication group it goes through the log like every other write.
If the commit's outcome could not be confirmed, the request, its repeats and SHOW COMMIT return `OUTCOME_UNKNOWN stage=transaction_commit_sync` until the writer restarts and settles it. Until then other new commits with an ID or to several tables return `INTERNAL reason=transaction_recovery`.
In a [replication group](replication-group.md#synchronous-writes) no restart is needed. A repeat and SHOW COMMIT on the serving leader wait for the pending commit. Null from another member only means that it has not applied such a commit yet.
Results stay known for `limits.request_id_window_ms` and within `limits.request_id_max_bytes` together, 10 minutes and 64 MiB by default. The oldest leave first. After that the same ID is a new request, so stop repeating within the window. [Server flags](../SERVER_FLAGS.md#transactions-and-change-feed)
A result larger than the whole bound returns `INVALID_ARGUMENT reason=id_result_too_large` before anything is written.
IDs need a writable server and the `commit_groups` feature, which new directories enable. Without the feature a new ID returns `INVALID_ARGUMENT reason=feature_disabled feature=commit_groups`.
A full restore keeps the IDs of the commits in the backup. With SKIP DAMAGED it also keeps the IDs of commits whose chunks were left out, so use new IDs to write those chunks again. A restore from a WAL archive keeps the IDs of the commits that it restores and that were known at the restore point. RESTORE TABLE and followers do not take IDs over, so a repeat sent to a promoted follower is a new request.
