# Ordinary watch delivery rate

## Baseline at `f1bdea20`

| Stage | Work for each delivered change before batching the ring read |
| --- | --- |
| Commit capture | Block and whole-chunk writers copy the affected preimage and the appended WAL bytes into reusable thread-local producer buffers. Each publishes its revision in its producer queue and clears its completion bound. `src/block_ops.cpp:357–401`, `src/chunk_ops.cpp:90–160,277`, `src/change_feed.cpp:84–112,1431–1497`. |
| Sender and retained history | A sender samples the clock and checks every producer bound. It selects the lowest eligible revision by scanning the producer heads, replays the captured WAL in memory, allocates the typed entry and its row values, encodes one immutable RESP push, then appends it under the ring mutex. It wakes feed I/O every 64 entries and after the last entry of a scan. Whole-chunk writes can require every changed row to be decoded and encoded. `src/change_feed.cpp:332–350,645–864,866–961`, `src/feed_protocol.cpp:533–563`. |
| Ordinary watch output | Each frame required a ring lock, a binary search by revision, a shared entry reference, an unfiltered projection call that returned the same entry, and a progress clock read. Queuing adds one deque element and a reference to the existing wire bytes. `src/change_feed.cpp:1224–1311`, `src/feed_protocol.cpp:242–250`, `src/server_feed.cpp:32–36,366–372,542–590`. |
| Socket | The feed event loop handles publication, readiness and deadlines. Plain TCP already used `writev` or `WSASend` for up to 64 frames per call. A partial write accounts for each completed frame and the offset of the one in flight. TLS calls `SSL_write` with up to 16 KiB of the front frame and preserves its retry. `src/server_feed.cpp:703–805,808–873,943–1114`. |
| Lag or loss | Ordinary readers search only retained memory. A position below the ring floor or a spent output share takes the existing `resync` path. The writer can reclaim space under the ring mutex when the capture budget fills, and the socket has no part in that reservation or the commit decision. Slot catch-up owns a separate archive reader. `src/change_feed.cpp:291–319,1245–1274`, `src/server_feed.cpp:495–510,579–589`, `src/slot_watch.cpp:808–846`. |
| Benchmark reader | An empty buffer could cost one readiness poll in the watch loop and another inside the receive helper, before a receive of up to 4 KiB. The RESP parser copied line substrings, erased their prefixes from the input string, pushed bulk headers back to parse them again, and allocated a tree and bulk strings for each push. The reader validated each push, recorded its revision and timestamps under a mutex, then notified the drain waiter. `bench/server_bench_lib.cpp:369–393,507–522,601–645,737–781,950–974,1054–1118`. |

The two fast relaxed runs handled 105,745 and 109,522 requests/s, including 156,000 write requests per run. Each streamed about 145,000 changes and 60 MB of push data at about 40,000 changes/s. The watch was 79,287 and 81,557 revisions behind at the end of the requests. It used 3.39 CPU seconds in 3.71 elapsed seconds and 3.38 CPU seconds in 3.64 elapsed seconds, about 23 μs of reader CPU per change. Neither run resynced. The parsing thread was close to saturation. When TCP stops accepting bytes, ordinary delivery backs up in the watch's bounded output queue and the live ring. The aggregate CPU and revision samples do not show how much of the lag was already in the sender's raw queues or how much sat at each transport stage. Compare reader CPU per change using the same server to isolate that cost.

The 41,535 requests/s outlier had no end lag and a 1.85 s maximum request latency. In that run the disk reported 4.02 s of summed cache-flush time, the version clock recorded 1.15 s in its two durable ceiling extensions and 3.03 s of aggregate writer waits at the ceiling, and 26 requests longer than 100 ms accumulated 19.87 s of request time. The two fast watched runs recorded 0.008–0.010 s in extensions and zero ceiling wait. Even in relaxed mode the clock syncs the reservation file and directory before issuing tokens beyond the ceiling. Writers wait there with the version-clock mutex and condition variable (`src/version_clock.cpp:370–412,468–500,579–606`). Those counters establish a storage stall on the write path. They do not partition every delayed request among ceiling waits, checkpoint I/O and scheduling. Watch socket writes are nonblocking and run outside the ring lock, so their backpressure cannot make a writer wait for subscriber I/O.

The original issue measurements used a durable slot on `475cf093`. A live slot can read a completed change but holds it until the table's persisted durable frontier covers its revision, including in fsync-wal mode. The worker waits the configured interval between passes, 100 ms by default, and each pass flushes, syncs and persists the captured frontier before waking delivery. The phase of that timer and the work of the pass account for the slot-specific delay before socket delivery. `include/chunkdb/feed_slots.hpp:15`, `src/feed_slots.cpp:374–389,753–776,863–874`, `src/slot_watch.cpp:838–859`. The ordinary fsync-wal rerun at 5,000 requests had zero end lag in all three trials at roughly 7,400 requests/s. Its per-change latency was not recorded.

## Bounded batching

An unfiltered ordinary subscription copies up to 64 shared wire-frame references under one ring lock after one search. It stops at the remaining output share, and feed I/O enqueues the frames and attempts its scatter write outside the lock. Progress timing samples the clock once per mutation batch. The ring and queue keep their existing budgets, resync behavior and per-commit RESP frames. Filtered, CHUNKS, replication, catalog and slot watches keep their existing selection and projection paths. The separate slot archive replay work in #423 does not use the ordinary frame batch.

The benchmark consumes line headers and bulk payloads by advancing a receive-buffer cursor, compacts only when it needs more socket bytes and reads the watch in chunks of up to 16 KiB. Readiness for the first receive in a batch is reused. Small push trees use reusable scratch storage. Large pushes use the existing frame limits and heap-backed storage. One frame still undergoes RESP and watch validation before the observed revision advances.

## Reproduce

Set `BEFORE_BUILD_DIR` and `AFTER_BUILD_DIR` to the respective build directories on the measurement host. Alternate build order between repetitions. The no-watch run controls for the request rate in the same window.

```bash
args=(--server-mode spawn --port 0 --tests world --keyspace 2048 --clients 16 \
      --server-workers 16 --pipeline 1 --durability-mode relaxed --requests 200000 \
      --system-stats --report-cpu --output json)
for side in "$BEFORE_BUILD_DIR" "$AFTER_BUILD_DIR"; do
  "$side/chunkdb_server_bench" "${args[@]}" > "$side/control.json"
  "$side/chunkdb_server_bench" "${args[@]}" --watch default:1 --watch-delivery measure > "$side/watch.json"
done
bash scripts/bench/check_watch_lag.sh "$AFTER_BUILD_DIR/chunkdb_server_bench" relaxed 105000 watch-relaxed
bash scripts/bench/check_watch_lag.sh "$AFTER_BUILD_DIR/chunkdb_server_bench" fsync-wal 7000 watch-fsync-wal
```

To isolate the reader, use the same server binary with each benchmark binary, restarting with a fresh directory and repeating the table setup between trials. To isolate the server, keep the new benchmark binary and repeat with each server build. Start the server in a separate terminal.

```bash
SERVER_BUILD_DIR/chunkdb_server --host 127.0.0.1 --port 4242 --auth none \
  --data-dir FRESH_DATA_DIR --workers 16 --durability relaxed --checkpoint-updates 512 \
  --checkpoint-wal-bytes 1048576 --wal-group-commit-updates 8 \
  --max-loaded-chunks 16384 --max-open-wal-streams 1024
```

```bash
chunk-cli --uri chunk://127.0.0.1:4242/ 'CREATE TABLE default (bits bits(16)) CHUNK 16 x 16'
BENCH_BUILD_DIR/chunkdb_server_bench --server-mode external --host 127.0.0.1 --port 4242 \
  --tests world --keyspace 2048 --clients 16 --pipeline 1 --requests 200000 \
  --watch default:1 --watch-delivery measure --report-cpu --output json
```

For paired send-to-receipt measurements, use the same new benchmark driver against both server builds. Enable `feature_activation` and `write_tags` in each fresh measurement directory. Keep the table and server settings identical, and keep other writers off the table. Set `SIDE` to the server build label for each pair.

```bash
chunk-cli --uri chunk://127.0.0.1:4242/ "ENABLE FEATURE 'feature_activation'"
chunk-cli --uri chunk://127.0.0.1:4242/ "ENABLE FEATURE 'write_tags'"
tagged=(--server-mode external --host 127.0.0.1 --port 4242 --tests world --keyspace 2048 \
        --clients 16 --pipeline 1 --requests 200000 --track-write-delivery --report-cpu --output json)
"$AFTER_BUILD_DIR/chunkdb_server_bench" "${tagged[@]}" > "$SIDE.tagged-control.json"
"$AFTER_BUILD_DIR/chunkdb_server_bench" "${tagged[@]}" --watch default:1 --watch-delivery measure > "$SIDE.tagged-watch.json"
```

Retain both reports and the calibrated minimum rate across the comparison. Compare watch CPU seconds per change, request rate, first catch-up to the write frontier, delivery counts, resyncs and send-to-receipt p50 and p99. The commit-to-receipt histogram is a separate diagnostic for a wall-clock build on the same host. Tagging adds request and feed metadata, so the tagged measurements use tagged controls. The original slot target still needs its own measurement and any change to the durable frontier cadence needed to meet it.
