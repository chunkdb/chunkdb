# Examples

```cql docs-check session=main
PING
FLUSH WAL
```

```output
PONG
OK
```

For a server-directory backup or online table restore, configure `--backup-dir`. A streamed backup needs a client that reads the backup reply and can be restored offline. See [Backup and restore](../../BACKUP.md).
Use [SHOW TABLE STATS](../chunks/table-stats.md#table-stats) for per-table block counts, storage usage, and transaction usage.
To inspect metrics:

```sh docs-check-shell
chunk-cli --uri "$CHUNKDB_URI" "SHOW METRICS" | sed -n '1,2p'
```

```output
# HELP chunkdb_commands_total Commands processed, by command class and outcome.
# TYPE chunkdb_commands_total counter
```

[Server reference index](../SERVER.md)
