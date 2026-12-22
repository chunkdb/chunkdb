# Connection administration

- `id` is the unsigned 64-bit identifier from SHOW CONNECTIONS or HELLO. It is scoped to the server process.

## Returns

- SHOW CONNECTIONS: an array of maps with `id`, `user`, `peer`, `state`, `statement`, and `progress`.
- CANCEL: `{cancelled: bool}`, indicating whether cancellation was accepted before the target statement's decision boundary.
- KILL CONNECTION: `{killed: bool}`, indicating whether closure was requested for the target connection. An accepted self-kill includes `reason: "self_kill"`.

## Notes

Connection identifiers are exact unsigned integers scoped to the server process.
A user may list and control connections of the same live user incarnation; ADMIN on `*` permits access to all connections, and MONITOR lists all connections without controlling them.
Dropping and recreating a user does not grant the replacement user access to the previous user's connections.
An empty user or statement is null in SHOW CONNECTIONS, and `statement` contains only the statement verb.
`progress` reports work while RESTORE TABLE is copying or awaiting publication, BACKUP STREAM is sending its file inventory and contents, CHECK TABLE is checking chunks, or CREATE INDEX is building an index.
CHECK TABLE reports chunks as files.
CREATE INDEX adds `chunks_done` and the estimated `chunks_total` to the progress map and sets the file and byte counters to zero.
At other times `progress` is null.
A listing that exceeds 1048576 encoded bytes returns `OUT_OF_RANGE reason=response_limit` without a partial listing. `BUSY reason=reply_budget` indicates that the listing output reserve is occupied.
Missing, unauthorized, idle, self, and decision-entered targets return `cancelled: false`. Missing or unauthorized KILL CONNECTION targets return `killed: false`.
Killing a connection preserves the real outcome of a statement that already entered its decision boundary.
When KILL wins before the decision on a queued or running statement, the target can receive `CANCELLED reason=connection_killed applied=false` before closing. See [connection-closing replies](../../protocol/connection-closing-replies.md#connection-closing-replies).
Self-KILL returns its reply before closing the connection.
These statements also run inside an open or aborted transaction and on a read-only server.

Between requests, a parked connection releases its line and ordinary reply reservations. An incomplete request or a stalled reply holds its applicable reservation until it can proceed or its [transport deadline](../../protocol/deadlines.md) closes the connection.
Closely spaced requests can reuse the worker that sent the previous reply, including over TLS. With spare workers, a recently active plain connection can wait on its worker for up to 16 ms from the start of the reply write. Queued work can make the worker give up the connection sooner. Quiet connections return to the shared I/O owner.
When a parked plain TCP connection sends a complete request, the shared I/O owner can pass it directly to an available statement worker.
The server can greet new connections while all statement workers are busy. The shared I/O owner handles partial request bodies and continues replies that wait for the client to read. BACKUP STREAM returns its statement worker after preparing the copy.

[Server reference index](../SERVER.md)
