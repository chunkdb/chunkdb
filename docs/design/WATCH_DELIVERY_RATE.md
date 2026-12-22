# Watch delivery rate

This note describes how a committed change reaches a watch in the current server, and how to measure the delay. [Change-feed ordering](CHANGE_FEED_DESIGN.md) gives the rules for order and retention.

## Path of one change

1. The writer copies the earlier row or chunk and the WAL frame into its own queue. A relaxed write then clears its revision bound once the change is published in memory, before any checkpoint work. A WAL append that can still reject the write happens before that.
2. The table's sender reads the clock and every writer's bound. All revisions below that cut are complete.
3. It decodes the changes of the cut in revision order and encodes each once. It adds up to 16 entries to the ring in memory under one lock, and at most 64 KiB or an eighth of the feed budget unless one change is larger. It wakes the feed I/O thread after 64 entries and before it waits.
4. The feed I/O thread takes encoded frames of the ring for an ordinary watch under one lock, and sends them with one call: up to 256 frames on plain TCP, 64 with TLS or on Windows, and about 64 KiB. Only an unsent rest enters the watch's queue.

A change of one frame in a table with a single byte-aligned fixed column of up to 64 bits keeps its rows packed. The sender encodes them directly, and the first typed reader or projection expands them once outside the ring lock.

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
A pass without new changes writes nothing. An active slot replaces and syncs its record in each pass that advances, before the push. On the SATA SSD of the measurements below, a slot watch of a native table received changes after 16 ms at p50 and 25 ms at p99.

## Measure delivery

```bash
tracked=(--server-mode spawn --port 0 --tests world --keyspace 2048 --clients 16
         --server-workers 16 --pipeline 1 --durability-mode relaxed --requests 200000
         --track-write-delivery --watch default:1 --watch-delivery measure --system-stats --report-cpu --output json)
"$AFTER_BUILD_DIR/chunkdb_server_bench" "${tracked[@]}" > watch.json
"$AFTER_BUILD_DIR/chunkdb_server_bench" "${tracked[@]}" --watch-stage-timing > watch.stages.json
jq '.results[0].watchers[0].write_delivery | {producer_cut, stages}' watch.stages.json
```

`--track-write-delivery` matches every pushed change with the write that caused it. `--watch-stage-timing` adds the stages below. Run a pair without it, because the timing itself has a cost.
`producer_cut` shows how often an unfinished write limited the sender's cut. The [benchmark guide](../../bench/README.md) lists the delivery rates and CPU counters.
For a durable slot use `--watch default:1:slots`, `--durability-mode fsync-wal`, `--no-shared-durability-log` and `--requests 5000`. Stage timing needs an ordinary watch.

| Stage | Interval |
| --- | --- |
| `send_to_write_reply`, `write_reply_to_observed` | Request to its checked reply, then to the parsed push |
| `write_reply_to_cut` | Reply to the start of the sender's cut that contains the change |
| `cut_to_decode` | Start of that cut to the decode of this change |
| `write_reply_to_decode` | The two intervals above together |
| `version_clock_wait`, `wal_batch_flush`, `inline_checkpoint` | Work inside the write, for the writes that did it. The last needs `--foreground-relaxed-checkpoints`. |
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

At `517b304b`, before rows were packed, the relaxed command above on AMD Ryzen 5 4600H, Linux, Release, four runs.

| Requests/s | Send to receipt p50 ms | Send to receipt p99 ms |
| ---: | ---: | ---: |
| 98,408 | 7.4 | 61.9 |
| 107,015 | 160.7 | 241.7 |
| 107,496 | 243.0 | 312.0 |
| 35,701, with a write stall | 80.0 | 171.6 |

The jump between the first two rows fits a queue that forms near the delivery capacity. Those runs have no rate limit: 16 clients, the server and the reader share 12 hardware threads, and the reader gets too little processor time.

At `03ba87a9`, with 16 clients that send at a set rate (`--request-rate`), median of five runs. No run had a resync or a backlog after the last write.

| Requests/s | Send to receipt p50 ms | Send to receipt p99 ms | Highest p99 ms |
| ---: | ---: | ---: | ---: |
| 42,000 | 0.15 | 1.23 | 2.52 |
| 60,000 | 0.21 | 2.70 | 3.23 |
| 75,000 | 0.39 | 4.95 | 9.61 |

The budget is 5 ms p50, 20 ms p99 and a drain under 1 s. Check it at a rate that the machine sustains beside the clients, and give a fifth argument to set that rate:

```bash
scripts/bench/check_watch_lag.sh build/chunkdb_server_bench relaxed 41411 watch-lag 42700
``` Without a limit the clients reach about 100,000 requests/s, and p50 varied from 3 to 60 ms.
One sender per table decodes and encodes all its changes, so a table with a very high write rate can build a backlog there.
