# Server statement syntax and replies

## Syntax

```text
PING
FLUSH WAL
SHOW METRICS
BACKUP TO 'destination' [SKIP DAMAGED]
BACKUP STREAM
RESTORE TABLE table FROM 'backup' [AS name]
PROMOTE TABLE table
RELOAD TLS
SHOW CONNECTIONS
CANCEL id
KILL CONNECTION id
```

## Returns

- PING: `PONG`. A pipeline receives one reply per command in request order until the connection closes. Small replies, including block command replies, can arrive together. See [protocol framing](../../protocol/reply-encoding.md#pipelined-replies).
- FLUSH WAL: `OK` after every write acknowledged before its arrival is durable. Shared durability segment deletion proceeds independently.
- A failed FLUSH WAL sync reports `OUTCOME_UNKNOWN stage=barrier_sync` and the affected table. Later barriers report the fence until RECOVER TABLE or a writer restart runs recovery. FLUSH WAL still attempts the other tables.
- See [Manual promotion](../tables/manual-promotion.md) for PROMOTE TABLE.

[Server reference index](../SERVER.md)
