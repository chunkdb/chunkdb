# Read-only server

`--read-only` serves a live data directory or a completed [backup](../BACKUP.md#3-inspect-a-backup) without changing it.

```sh
chunkdb_server --read-only --data-dir ./data --port 4243
```

## Statements

GET BLOCK, GET CHUNK, GET AREA, GET BLOCKS, SCAN CHUNKS, AGGREGATE, EXPLAIN, DESCRIBE, the SHOW statements except SHOW COMMIT, PING, RELOAD TLS, CANCEL and KILL CONNECTION work.
[GET BLOCKS WHERE](../reference/blocks/block-value-lookups.md) uses a secondary index while its saved coverage matches the chunk files. Otherwise use ALLOW SCAN from the first page.
COMMIT, ROLLBACK, UNWATCH and ACK answer as they do when nothing is open.
Every other statement, such as a write, WATCH, BEGIN, FLUSH WAL, CHECK TABLE or BACKUP, returns `INVALID_ARGUMENT reason=invalid_argument`.
On a standalone server, REPLICATION HELLO returns `INVALID_ARGUMENT reason=replication_fenced` and REPLICATION FETCH returns `AUTH_FAILED reason=peer_required`; see [Replication group protocol](../protocol/replication-group.md).

## Beside a writer

A read-only server can run beside a standalone writer. A member of a [replication group](../reference/server/replication-group.md) refuses one, because it holds the directory's serving lease alone.
The read-only server holds a shared lease under `.chunkdb.lock` and creates that file if needed. If the directory is on a read-only mount and has no lease file, open it once on a writable mount.

Reads see what the writer has put in its files; a relaxed table can keep the latest changes in the writer's memory until FLUSH WAL.
GET BLOCK and GET CHUNK keep the chunk in memory, within `--max-loaded-chunks`. GET AREA and SCAN CHUNKS use chunks in memory and read others from the files without keeping them.
After the writer changes a table, the next read of each of its chunks loads that chunk again.
A load waits up to about 250 ms for a moment when the writer is not updating the table's files, and then returns an error. A writer that changes a table without pause can make its reads fail.
After such a change, area reads and scans look only at the changed chunks to find the table's chunks. They read every chunk once after a writer restart, COMPACT TOMBSTONES, or more than 4096 chunk file writes since their last read.

The tables, columns and users are the ones that exist at startup.
Restart the read-only server after the writer creates, alters, drops or swaps a table or changes users.
Until then, a dropped table returns an error. In an altered table, chunks written after the change return an error and the others keep the old columns.

## When it refuses to start

A read-only server runs no recovery, checkpoints or maintenance. If the last writer stopped without closing the directory, start the server once without `--read-only` to recover it.
It also refuses a directory with an unfinished table swap or promotion, and a directory whose writer is recovering a table or finishing a migration. Try again once the writer has finished.
A table with `shared_durability_log` needs a running writer, a clean writer shutdown or a completed directory backup.
With `--auth scram` the directory must already have users, because `--read-only` does not create the first administrator.
A users file that others can access is left as it is, and the server logs a warning.

See [Server flags](../SERVER_FLAGS.md#directory-and-shared-resources) for the other options.
