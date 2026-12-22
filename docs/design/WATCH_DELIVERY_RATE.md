# Watch delivery rate

This note describes how a committed change reaches a watch in the current server, and how to measure the delay. [Change-feed ordering](CHANGE_FEED_DESIGN.md) gives the rules for order and retention.

## Path of one change

1. The writer copies the earlier row or chunk and the WAL frame into its own queue, then clears its revision bound.
2. The table's sender reads the clock and every writer's bound. All revisions below that cut are complete.
3. It decodes the changes of the cut in revision order, encodes each once and adds it to the ring in memory. It wakes the feed I/O thread after 64 entries and at the end of the cut.
4. The feed I/O thread takes up to 64 encoded frames of the ring for an ordinary watch under one lock, and sends them with one call.

Every watch with the same content shares one encoded frame. Watches with filters get their own projection.

A reader that is slow fills its output share first. An ordinary watch then receives `resync`. A slot watch reads the missing changes from the archive.
The writer never waits for a subscriber. It can wait only for the ring's lock while it reclaims space.

## Delay of a slot watch

A slot watch sends a change only after the table's durable frontier covers it.

| Table | Default interval between frontier passes |
| --- | --- |
| Native `fsync-wal` | 5 ms after the previous pass |
| Other | 100 ms |

`--slot-sync-ms` sets one interval for every table. Positions from ACK are saved every 100 ms on the same worker, and retention runs there too.
A pass without new changes writes nothing. An active slot adds one sync of the slot record for each pass that advances.

## Measure delivery

```bash
tracked=(--server-mode spawn --port 0 --tests world --keyspace 2048 --clients 16
         --server-workers 16 --pipeline 1 --durability-mode relaxed --requests 200000
         --track-write-delivery --watch default:1 --watch-delivery measure --system-stats --report-cpu --output json)
"$AFTER_BUILD_DIR/chunkdb_server_bench" "${tracked[@]}" > watch.json
"$AFTER_BUILD_DIR/chunkdb_server_bench" "${tracked[@]}" --watch-stage-timing > watch.stages.json
jq '.results[0].watchers[0].write_delivery.stages' watch.stages.json
```

`--track-write-delivery` matches every pushed change with the write that caused it. `--watch-stage-timing` adds the stages below. Run a pair without it, because the timing itself has a cost.
For a durable slot use `--watch default:1:slots`, `--durability-mode fsync-wal` and `--requests 5000`. Stage timing needs an ordinary watch.

| Stage | Interval |
| --- | --- |
| `send_to_write_reply`, `write_reply_to_observed` | Request to its checked reply, then to the parsed push |
| `write_reply_to_cut` | Reply to the start of the sender's cut that contains the change |
| `cut_to_decode` | Start of that cut to the decode of this change |
| `write_reply_to_decode` | The two intervals above together |
| `decode`, `encode` | WAL replay and expansion, then encoding |
| `encode_to_ring` | Encoded frame to the ring, with the ring lock and eviction |
| `ring_to_queue`, `queue_to_socket` | Ring to the watch's queue, then to the send that takes the last byte |
| `socket_to_recv`, `recv_to_observed` | Send to the client's receive, then to the parsed push |

Stages can overlap, so an interval can be negative. Percentiles of stages do not add up to the total.

## Compare two builds

```bash
args=(--server-mode spawn --port 0 --tests world --keyspace 2048 --clients 16
      --server-workers 16 --pipeline 1 --durability-mode relaxed --requests 200000
      --system-stats --report-cpu --output json)
for side in "$BEFORE_BUILD_DIR" "$AFTER_BUILD_DIR"; do
  "$side/chunkdb_server_bench" "${args[@]}" > "$side/control.json"
  "$side/chunkdb_server_bench" "${args[@]}" --watch default:1 --watch-delivery measure > "$side/watch.json"
done
```

The run without a watch is the control for the request rate. Alternate the order of the builds.
Compare the request rate, the reader's CPU time per change, the delivery counts, the resyncs and the time to catch up after the last write.

## Measurements

At `bdb6239b`, the relaxed command above without stage timing, AMD Ryzen 5 4600H, Linux, Release, four runs. Every run matched all 144,760 to 144,826 changes and had no resync.

| Requests/s | Send to receipt p50 ms | Send to receipt p99 ms | Revisions behind at the end |
| ---: | ---: | ---: | ---: |
| 99,763 | 40.49 | 223.37 | 5,611 |
| 96,290 | 79.86 | 262.72 | 0 |
| 106,694 | 68.64 | 150.11 | 0 |
| 101,715 | 111.78 | 202.73 | 0 |

One sender per table decodes and encodes all its changes, so a table with a very high write rate can build a backlog there.
