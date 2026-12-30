# Server statement syntax and replies

## Syntax

```text
PING
FLUSH WAL
SHOW METRICS
SHOW REPLICATION GROUP
ALTER REPLICATION GROUP ADD MEMBER 'id' [AT CONFIGURATION n]
ALTER REPLICATION GROUP REMOVE MEMBER 'id' [AT CONFIGURATION n]
ALTER REPLICATION GROUP REPLACE MEMBER 'id' [WITH 'successor'] [AT CONFIGURATION n]
ALTER REPLICATION GROUP TRANSFER LEADERSHIP [TO 'id']
BACKUP TO 'destination' [SKIP DAMAGED]
BACKUP STREAM
RESTORE TABLE table FROM 'backup' [AS name] [ALLOW SPLIT]
PROMOTE TABLE table
RELOAD TLS
SHOW CONNECTIONS
CANCEL id
KILL CONNECTION id
```

## Returns

- PING: `PONG`. A pipeline receives one reply per command in request order until the connection closes. See [protocol framing](../../protocol/reply-encoding.md#pipelined-replies).
- FLUSH WAL: `OK` after every write acknowledged before its arrival is durable. It needs WRITE or higher in at least one grant. A failed sync returns `OUTCOME_UNKNOWN stage=barrier_sync` with the affected `table`, after the other tables were attempted. Later barriers report the fence until RECOVER TABLE or a writer restart. See [Make earlier writes durable](../../durability/flush-wal.md).
- SHOW METRICS: Prometheus text. See [SHOW METRICS](metrics.md).
- SHOW REPLICATION GROUP: the local membership state. ALTER REPLICATION GROUP returns `OK` after the membership change commits. TRANSFER LEADERSHIP returns a map with the new leader. See [Replication group membership](replication-group.md) for use and [Replication group protocol](../../protocol/replication-group.md) for reply fields and errors.
- BACKUP TO, BACKUP STREAM and RESTORE TABLE: see [Online backup and restore](backup-and-restore.md).
- PROMOTE TABLE: see [Manual promotion](../../protocol/manual-promotion.md).
- RELOAD TLS: `OK`. See [RELOAD TLS](tls.md).
- SHOW CONNECTIONS, CANCEL and KILL CONNECTION: see [Connection administration](connections.md).

[Server reference index](../SERVER.md)
