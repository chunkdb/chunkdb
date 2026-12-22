# Examples

Run the examples as `admin` on a fresh server to reproduce the slot owner and starting revision.

```cql docs-check session=main
CREATE TABLE feed_demo (kind u8) CHUNK 2 x 2
CREATE SLOT 'consumer' ON feed_demo
SHOW SLOTS ON feed_demo
```

```output
OK
OK
1)
  table = feed_demo
  name = consumer
  epoch = <epoch>
  acked = 0
  revision = 0
  lag_revisions = 0
  retained_bytes = 0
  attached = false
  peer = NULL
  last_ack_ms = NULL
  lost = false
  lost_reason = NULL
  filters:
    area = NULL
    areas = NULL
    column_ids = NULL
    columns = NULL
    no_before = false
    chunks = false
    channels = NULL
  owner = admin
  partitions:
    1) partition = 0, acked = 0, attached = false, peer = NULL, last_ack_ms = NULL
```

To watch the table from a separate terminal:

```sh docs-check-watch
chunk-cli --uri "$CHUNKDB_URI" watch feed_demo
```

```output
start <epoch>:0
change revision 1 time_ms <time-ms> user admin
  block 0 0: (absent) -> {kind = 1}
```

After the start line, write in the shell:

```cql docs-check session=main
SET BLOCK 0 0 IN feed_demo kind = 1
```

```output
1
```

Press Ctrl-C to stop the CLI watcher; it sends UNWATCH.
For a slot, start the watcher at its saved position:

```sh docs-check-replay
chunk-cli --uri "$CHUNKDB_URI" watch feed_demo --slot consumer
```

```output
start <epoch>:0
schema <epoch>:1 version 1
change revision 1 time_ms <time-ms> user admin
  block 0 0: (absent) -> {kind = 1}
```

This command replays the preceding change because the slot has not acknowledged it yet.
The CLI acknowledges a change after printing it.
After stopping that watcher, remove the slot when you no longer need its retained history:

```cql docs-check session=main
DROP SLOT 'consumer' ON feed_demo
```

```output
OK
```

[Feed reference index](../FEED.md)
