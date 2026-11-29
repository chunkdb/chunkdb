# Server statement syntax and replies

## Syntax

```text
PING
FLUSH WAL
SHOW METRICS
BACKUP TO 'destination' [SKIP DAMAGED]
BACKUP STREAM
RESTORE TABLE table FROM 'backup' [AS name]
RELOAD TLS
SHOW CONNECTIONS
CANCEL id
KILL CONNECTION id
```

## Returns

- PING: `PONG`. A pipeline of PING commands receives one ordered `PONG` per command. Several replies can arrive together. See [protocol framing](../../protocol/reply-encoding.md).
- FLUSH WAL: `OK` after every write acknowledged before its arrival is durable.
- A failed FLUSH WAL sync reports `OUTCOME_UNKNOWN stage=barrier_sync` and the affected table. Later barriers report the fence until RECOVER TABLE or a writer restart runs recovery. FLUSH WAL still attempts the other tables.

[Server reference index](../SERVER.md)
