# Manual promotion

`PROMOTE TABLE t` returns a map with bulk strings `table`, `epoch` and `parent_epoch`, and an unsigned `fork_revision`. Epochs are 32 lowercase hexadecimal digits. The server encodes the success reply before publishing the decision and returns it once the new epoch is durable and serving the table name.

Block, chunk and area writes on a follower return `INVALID_ARGUMENT reason=follower` before disk admission. Promotion of an already writable table returns `INVALID_ARGUMENT reason=not_follower`. An unconfirmed publication or failure opening the durable successor returns `OUTCOME_UNKNOWN stage=table_promotion table=...`. Recover the table and inspect its role and epoch before retrying.

Clients should refresh version tokens when the epoch changes. Resume table watches using an epoch and revision together. Rediscovery after transport loss leaves the outcome of an unanswered mutation unresolved.

The `failover` feature adds `PROMOTE TABLE`, the HELLO `replication` map, and `role` and `epoch` to the entries in SHOW STATUS `tables`.

The HELLO role is a bulk string. `primary` means only primary tables or an empty catalog, `follower` means only follower tables, and `mixed` means both. In a [replication group](replication-group.md) the leader sends `primary` and the others `follower`. `unknown` applies to a server that waits for its group or for its first copy, a catalog awaiting recovery or a table out of service, including after failed feed cleanup. The `read_only` Boolean reports the server's access mode independently. HELLO reports local state at login. Check the target table's serving state before routing writes.

Promotion on another server does not change this server's HELLO role or redirect its clients. See [Operate a follower table](../REPLICATION.md#promote-a-follower).
