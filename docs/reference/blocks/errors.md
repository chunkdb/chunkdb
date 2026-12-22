# Errors

| Error | When | What to do |
| --- | --- | --- |
| CONDITION_FAILED | Without RETURNING: the IF condition is false or unknown; `current` is the chunk's version. | Read the block again and decide again. |
| CONFLICT | Your transaction loses its snapshot. | Follow [Retry a transaction](../../TRANSACTION_RETRY.md). |
| INVALID_ARGUMENT | A second PUBLISH in one transaction, or a NULL message. | Publish one message per transaction. |
| INVALID_ARGUMENT | A value, column, or required field is invalid, or a computed value is NULL for a column without NULL. | Check [Tables](../TABLES.md) and [Expressions](../expressions/expressions.md). |
| INVALID_ARGUMENT | You run SET BLOCK or DELETE BLOCK on a server started with `--read-only`. | Run it on a server started without `--read-only`. |
| INVALID_ARGUMENT reason=feature_disabled | PUBLISH on a table without the `messages` feature. | Run `ENABLE FEATURE 'messages'`, see [Tables](../tables/feature-activation.md#feature-activation). |
| INVALID_ARGUMENT reason=follower | The destination is a follower. | Write on the primary. |
| INVALID_ARGUMENT reason=id_reused | The ID names an earlier commit with another request. Nothing changed. | See [Request IDs](../../protocol/request-ids.md). |
| NO_TABLE | The table is absent or inaccessible. | Create it or request access. |
| OUT_OF_RANGE | A computed value does not fit its column, such as `coins - 3` below zero in a u16 column. | Change the expression or add a condition. |
| OUT_OF_RANGE | A GET BLOCK reply exceeds 67108864 encoded bytes. | Request fewer COLUMNS. |
| OUT_OF_RANGE reason=returning_limit | The RETURNING rows exceed a bound; nothing changed. | Return fewer columns. |
| PERMISSION_DENIED | You lack READ or WRITE. | Request the required right. |
| PROTOCOL `reason=parameter_frame_limit` | A message parameter frame exceeds `max_message_bytes` and the server closes the connection. | Reconnect and send a shorter message. |
| SYNTAX | A message literal exceeds `max_message_bytes`. | Send a shorter message. |
| VERSION_MISMATCH | Without RETURNING: another write changed the chunk. | Read it again and recompute your update. |

[Block reference index](../BLOCKS.md)
