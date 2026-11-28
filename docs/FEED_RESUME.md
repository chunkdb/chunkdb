# Resume a consumer

You reconnect a consumer and rebuild its state when retained history is unavailable.
Use a dedicated connection with READ on the table. Creating or dropping a slot requires table ADMIN.
See [Change feed](CHANGE_FEED.md) for epochs, revisions, and durable slots.

## Retain changes

Create a slot before the writes you need to retain:

```cql docs-check
CREATE TABLE world (kind u8) CHUNK 2 x 2
CREATE SLOT 'consumer' ON world
```

```output
OK
OK
```

With no application-saved position, let the slot supply its start position:

```sh
chunk-cli --uri "$CHUNKDB_URI" watch world --slot consumer
```

After applying each fully delivered change, acknowledge its revision through your client API. You can also acknowledge progress after applying all preceding changes.
The CLI acknowledges after printing, which is useful for inspection rather than atomic external processing.
Persist the applied epoch and revision with your output before acknowledging.
Reconnect AFTER the saved epoch and revision and skip changes you already applied. In the CLI use `--after "$epoch:$revision"`.

## Rebuild after resync

1. Keep consuming and buffering the stream after resync. On a second connection, read DESCRIBE and fetch the area with GET AREA, or page through a larger table with SCAN CHUNKS WITH DATA.
2. Replace the scanned state, removing blocks or chunks absent from the replacement. Keep each returned chunk version.
3. Replay buffered events in order, applying changes to each chunk only above the version read for it. For CHUNKS, use each entry's chunk version. Save the applied feed position with the state before acknowledging it.

To start from a writer's scan, use `SCAN CHUNKS FROM table WITH DATA` and keep the first page's `epoch` and `position`.
Start WATCH AFTER that position on another connection, buffer its changes, and finish the scan using AFTER coordinates.
For a scan with `AREA ... TO ...`, use the same bounds in `WATCH ... AREA ... TO ... AFTER ...`.
For a scan with `AREA AROUND`, keep only changes whose chunk coordinates are within the scan's radius of its center.
Keep the first position across every page; later page positions do not replace the baseline cut.
Pages outside a transaction do not share a snapshot, so retain each returned chunk version and skip older replayed changes when applying the buffer.
A first watch can resume at the retained floor even when no earlier watcher existed; a lost prefix still requires resync and a new baseline.
A write committed between the first page and a first WATCH makes that watch resync; open another watch on the table before the first page and keep it open until WATCH AFTER starts to retain those writes, with CHUNKS when you resume with CHUNKS.
A server started with `--read-only` returns null for position, so its scans cannot establish this writer frontier.
A scan with WHERE follows the same steps; see [Filter a scan](reference/CHUNKS.md#filter-a-scan) for the conditions that converge.

## If it fails

- `resync`: rebuild; an old epoch, restart, expired ordinary history, or overflow can make resume unavailable.
- `SLOT_LOST`: rebuild state and recreate the slot before consuming new changes. Drop any existing lost slot first.
- `SLOT_BUSY`: close the slot's other watcher.
- `BUSY`: close another watcher or wait for capacity.
- `OUT_OF_RANGE` on a slot watch: increase the table's `feed_buffer_bytes` if an event cannot fit.
- `TIMEOUT reason=ack_timeout`: reconnect from the last applied position and acknowledge completed work before the mutation deadline.
- `INTERNAL`: run RECOVER TABLE on the table or restart the affected writer, then watch again from your saved position; ordinary consumers rebuild their state after resync.

See [Feed statements](reference/FEED.md) for options and acknowledgement rules.
