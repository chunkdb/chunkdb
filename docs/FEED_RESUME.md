# Resume a consumer

Use a dedicated connection with READ on the table. Another user's slot also requires ADMIN on `*`. Creating or dropping a slot requires table ADMIN. See [Change feed](CHANGE_FEED.md) for epochs, revisions and durable slots.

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

After applying each fully delivered change, persist its epoch and revision with your output before acknowledging through your client API. You can also acknowledge progress after applying all preceding changes. The CLI acknowledges after printing.

For a manual watch, reconnect AFTER the saved epoch and revision and skip changes you already applied. In the CLI use `--after "$epoch:$revision"`. For a partitioned slot, save an applied position per partition. When reattaching several partitions with one AFTER, use the lowest applied revision among them in the shared epoch and deduplicate per partition. If a same-epoch saved ACK is ahead of your application position, rebuild the affected state.

A [member watch](reference/feed/member-groups.md) rejoins with its member name and ACK TIMEOUT. Omit AFTER, deduplicate per assigned partition and use the new generation in each ACK.

## Rebuild after resync

Rebuild from a watch that covers every change needed for the state you keep. CHANNEL delivers only commits that publish on the selected channels.

1. Keep consuming and buffering the watch after resync. Open a second connection to the same writer and page through `SCAN CHUNKS FROM world WITH DATA`, with matching AREA bounds for an area watch. Every page's `epoch` must match the watch's epoch. A read-only server can share that epoch while missing writes still batched in the writer's memory.
2. Discard the in-progress scan and its buffer if the watch sends another resync, ends, or reports a different epoch, or if a scan page has a different epoch. Start over from a valid watch position.
3. For a slot consumer, after the last baseline read, run `FLUSH WAL` on the same writer from a session with WRITE or higher on at least one grant. Wait for OK and confirm with DESCRIBE on that writer that the table still has the watch's epoch before publishing. The slot's durable frontier covers feed delivery. If the barrier fails, leave the rebuilt state unpublished.
4. Replace the state covered by the watch's filters and held partitions, removing blocks or chunks absent from the replacement. Replay buffered events in order, applying changes to a chunk only above the version read for it. For CHUNKS, use each entry's chunk version. Save the applied feed position with the replacement state before acknowledging it.

```cql docs-check
FLUSH WAL
```

```output
OK
```

For a small area, use DESCRIBE and GET AREA in a BEGIN READ ONLY transaction on that same writer. Use the epoch and snapshot revision from DESCRIBE to check the baseline and replay only changes above the snapshot revision. Require COMMIT to succeed before publishing the baseline, along with the same watch and durability checks.

To establish the starting position from a writer's scan, keep the first page's `epoch` and `position`. Start WATCH AFTER that position on another connection to the same writer, buffer its changes and finish the scan using AFTER coordinates. Apply the same epoch, resync and publication checks. Keep the first position across all pages. Pages outside a transaction can see different states, so use each chunk's returned version to skip older replayed changes. Use the page position for WATCH AFTER. A returned chunk version is a conditional-write token and can include a name floor.

For `AREA ... TO ...`, use the same bounds in `WATCH ... AREA ... TO ... AFTER ...`. A watch takes no round area. For `AREA AROUND`, watch the box around it and keep changes within the scan's radius of its center and inside WITHIN. See [Filter a scan](reference/chunks/examples.md#filter-a-scan) for how to combine WHERE with a watch.

Start a watch before the first page to retain intervening writes, with CHUNKS if you will resume with CHUNKS. Keep it open until WATCH AFTER attaches. A first watch can still resume at the retained floor without an earlier watcher. If a write between the first page and WATCH was never retained, the new watch resyncs. A read-only server returns null for scan position.

## If it fails

- `resync`: rebuild; an old epoch, restart, expired ordinary history, or overflow can make resume unavailable.
- `SLOT_LOST` requires rebuilding state. Drop any existing lost slot, create a replacement and start consuming it before reading the replacement state.
- `SLOT_BUSY`: close the other watch holding the requested partitions or let its takeover finish.
- `BUSY`: close another watcher or wait for capacity.
- `OUT_OF_RANGE` on a slot watch: increase the table's `feed_buffer_bytes` if an event cannot fit.
- `TIMEOUT reason=ack_timeout`: reconnect from the last applied position and acknowledge completed work before the mutation deadline.
- For INTERNAL from a fenced table, run RECOVER TABLE or restart the writer, then reconnect with the saved position.

See [Feed statements](reference/feed/watch-and-slot-statements.md) for options and acknowledgement rules.
