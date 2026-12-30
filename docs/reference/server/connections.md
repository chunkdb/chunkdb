# Connection administration

```text
SHOW CONNECTIONS
CANCEL id
KILL CONNECTION id
```

Use `id` from SHOW CONNECTIONS or `connection_id` from HELLO as the unsigned 64-bit argument. The identifier is local to this server process.

## Returns

- SHOW CONNECTIONS: an array of maps with `id`, `user`, `peer`, `state`, `statement`, and `progress`.
- CANCEL: `{cancelled: bool}`, whether cancellation was accepted before the target statement's decision.
- KILL CONNECTION: `{killed: bool}`, whether closure was requested for the target connection. An accepted self-kill includes `reason: "self_kill"`.

`state` is `handshake`, `idle`, `queued`, `running`, `writing`, `watch` or `closing`. `statement` contains only the statement verb. An empty user or statement is null. The user `chunkdb.peer` is another member of the [replication group](replication-group.md), and `chunkdb.cluster` is another group of the [cluster](cluster.md).

`progress` is null except while one of these statements works:

| Statement | `files_done`, `files_total` | `bytes_done`, `bytes_total` |
| --- | --- | --- |
| RESTORE TABLE | Files copied. The totals stay while the table is published. | Bytes copied. |
| BACKUP STREAM | Files sent. | File bytes sent. |
| CHECK TABLE | Chunks checked. | Zero. |
| CREATE INDEX | Zero. The map adds `chunks_done` and the estimated `chunks_total`. | Zero. |

## Rights

A user may list and control the connections of the same user. ADMIN on `*` permits access to all connections, and MONITOR lists all connections without controlling them. A user that was dropped and created again does not get access to the previous user's connections.

These statements also run inside an open or aborted transaction and on a read-only server.

## Notes

Missing, unauthorized, idle and own targets, and statements that already entered their decision, return `cancelled: false`. Missing or unauthorized KILL CONNECTION targets return `killed: false`.

Killing a connection preserves the real outcome of a statement that already entered its decision. When KILL wins before the decision, the target can receive `CANCELLED reason=connection_killed applied=false` before closing. Self-kill returns its reply before closing the connection. See [connection-closing replies](../../protocol/connection-closing-replies.md#connection-closing-replies).

A listing that exceeds 1048576 encoded bytes returns `OUT_OF_RANGE reason=response_limit` without a partial listing. `BUSY reason=reply_budget` means that the reserve for listing replies is occupied.

[Server reference index](../SERVER.md)
