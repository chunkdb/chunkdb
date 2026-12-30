# Logs

The server writes a log to standard output and, with `--audit-log`, an audit log to a file.

## Server log

The server log goes to standard output. `--log-level` sets the lowest level written.
The INFO line `ready to accept connections` is written out as soon as the server accepts connections, also to a pipe or file; its `port` field names the port it listens on.
A server that waits for its [replication group](../reference/server/replication-group.md#create-a-group) writes that line for the wait and again when it serves. In between, the INFO line `waiting for the replication group` has the `reason` and the `detail` each time they change.

A writer refreshes a heartbeat file in its data directory. The log reports the first failed refresh at WARN, a heartbeat older than five seconds at ERROR, again every 30 seconds while it stays old, and its recovery at WARN.

A field value with a space, a quote, a backslash or a control character is quoted. A control character appears as `\x` and two hexadecimal digits, so a value never starts a new line.

`--slow-statement-ms` logs a WARN line for each statement that took at least that long.
The line names the statement verb, table, user, peer address, duration in milliseconds and, where the server knows it, the number of chunks read or written; it never contains values.
Slow-statement lines are WARN lines, so `--log-level error` leaves them out.

## Audit log

`--audit-log` appends one JSON object per line to the file, creating it readable and writable by its owner only.
Completed events enter a queue of up to 256 lines, and an audit writer appends and flushes them without a disk sync. Replies can arrive before their audit lines.
New events are dropped when the queue is full, and an event whose line is longer than 4096 bytes is dropped too. The server log reports the number dropped and the first file write failure.
The path must name a regular file or nothing yet.
These events are recorded:

| `event` | When |
|---|---|
| `login` | A login succeeds or fails. The user `chunkdb.peer` is another member of the replication group, and `chunkdb.cluster` is another group of the cluster. |
| `create_table`, `alter_table`, `drop_table`, `recover_table` | Schema statements and RECOVER TABLE; ALTER TABLE ... RENAME TO names both tables as `a,b`. |
| `create_index`, `drop_index` | Secondary index definition changes. |
| `promote_table`, `compact_tombstones` | PROMOTE TABLE and COMPACT TOMBSTONES. |
| `create_user`, `alter_user`, `drop_user`, `grant`, `revoke` | User and right statements. |
| `backup` | BACKUP TO or BACKUP STREAM. BACKUP STREAM records `change="stream"`. |
| `restore_table`, `swap_tables` | RESTORE TABLE, with the new table, and SWAP TABLES, with both tables as `a,b`. |
| `reload_tls` | RELOAD TLS. |
| `enable_feature` | ENABLE FEATURE. |
| `replication_hello` | REPLICATION HELLO peer admission. |
| `replication_join` | REPLICATION JOIN of a server that asks for a place in the group. It asks again every second, and only a new answer on its connection makes a line. |
| `migrate` | MIGRATE, with each table its steps name, once and in statement order, as `a,b`. |
| `create_slot`, `drop_slot` | Durable feed slot statements. |
| `apply_catalog` | APPLY CATALOG. |
| `alter_replication_group` | ALTER REPLICATION GROUP. |
| `create_cluster`, `create_range_map` | CREATE CLUSTER and CREATE RANGE MAP. |
| `cancel`, `kill_connection` | CANCEL and KILL CONNECTION, with the connection they name. |

Every line has `time_ms` (UTC milliseconds since the Unix epoch), `connection` (an identifier unique within the server process), `event`, `user`, `peer` and `ok`.
A failure adds `error_code`. A failed login also adds `reason`:

| `reason` | Meaning |
|---|---|
| `wrong_password` | The password proof is wrong. |
| `unknown_user` | No user has that name. |
| `banned` | The source address is banned, or banned for the names that the server has, on a server [without the users of its group](../protocol/replication-group.md#logins-before-the-first-copy). |
| `no_user` | HELLO names no user. |
| `invalid_user_name` | The user field is not a valid name. |
| `invalid_login` | The login line, its options or its frames are invalid, or a member of a replication group dials a server that is in no group or cannot read its peer secret. |
| `channel_binding` | The login is bound to another TLS connection, or is not bound on a server that requires binding. |
| `channel_binding_required` | The login is not bound and its user requires binding. |
| `stale_login` | The proof is right, but the user was dropped or its login settings changed before the login finished. |
| `max_connections` | The user has reached its connection limit. |

A failed login records the valid name from the full HELLO user field or the pending login's name for AUTH. This includes rejected options and terminal framing errors after the login line is read.
A failed login has an empty `user` when the name is unavailable or the user field is invalid. An invalid user field has reason `invalid_user_name`. A ban retains its `banned` reason. See [Users and rights](../USERS.md).
Lines add `table`, `target_user`, `slot`, `migration` or `target_connection` when the event names them.
`alter_user` lines add `change`, the form that ran: `verifier`, `add_verifier`, `drop_old_verifier`, `manages_users`, `limit` or `requires_channel_binding`.
Passwords, verifiers, parameter values and block data are never written.

```text
{"time_ms":1760000000000,"connection":4,"event":"login","user":"admin","peer":"198.51.100.23","ok":true}
{"time_ms":1760000000210,"connection":4,"event":"drop_table","user":"admin","peer":"198.51.100.23","ok":false,"error_code":"NO_TABLE","table":"missing"}
```

On Linux and macOS, SIGHUP makes the server reopen the audit log at its path, so you can rotate it by renaming the file and sending SIGHUP.
If the path cannot be opened, the server logs an error and keeps writing to the previous file.
The same SIGHUP also reloads the TLS certificate; see [TLS](tls-and-proxy.md#tls).
On Windows, rename the file and restart the server; until then it keeps writing to the renamed file.

See [Server flags](../SERVER_FLAGS.md#logs) for the options.
