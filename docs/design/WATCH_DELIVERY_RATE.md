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

## December 3 measurements

The published #434 samples at `630b39cf` matched every change against its originating write. All three runs ended at zero revision lag and the benchmark reader used 1.18–1.23 CPU seconds, down from 3.18–3.36 seconds in the two full-speed main runs.

| Requests/s | Send-to-receipt p50 | Send-to-receipt p99 | Longest request after socket send |
| ---: | ---: | ---: | ---: |
| 105,330 | 188.21 ms | 282.04 ms | 14.90 ms |
| 98,883 | 114.56 ms | 189.45 ms | 9.33 ms |
| 33,064 | 137.06 ms | 2,369.74 ms | 2,382.17 ms |

The full-speed runs place the long delay beyond request handling or inside the small socket send preceding the request timer. They recorded only end-to-end latency. The slow run also has a storage stall covered by #437.

## Early-wake experiment at `b98700b7`

The same workload produced these stage ranges across two full-speed runs. All 144,805 and 144,827 expected mutations matched, with zero resyncs. The reader used 1.25–1.26 CPU seconds.

| Interval | p50 (ms) | p99 (ms) |
| --- | ---: | ---: |
| Request send to validated write reply | 0.106–0.115 | 0.663–0.884 |
| Write reply to start of sender decode | 629.050–762.560 | 787.904–943.196 |
| Decode | 0.003 | 0.113–0.115 |
| Encode | 0.002 | 0.039–0.040 |
| Encode to ring append | 0.001 | 0.059–0.060 |
| Ring append to feed I/O queue | 0.234 | 2.679–2.987 |
| Feed I/O queue to complete socket write | 0.029–0.031 | 0.363–0.403 |
| Socket write to final-byte receive | 0.102–0.168 | 9.485–48.976 |
| Receive to parsed push | 0.165–0.168 | 1.249–1.373 |
| Write reply to parsed push | 629.821–763.122 | 788.303–943.661 |
| Request send to parsed push | 629.910–763.240 | 788.448–943.781 |

The full-speed runs handled 94,638–99,270 requests/s and ended 47,121–54,351 revisions behind, with 0.56–0.67 s to catch up. From those counts, delivery advanced about 43,000–48,000 revisions/s during writes and 81,000–84,000 revisions/s during catch-up. The two #437 stall runs handled 43,267–45,675 requests/s. Their reply-to-decode median was still 404–474 ms, and their 1,327–1,422 ms send-lag p99 tracked the same upstream wait. The measured regression accumulated before decode on the sender, with a separate socket receive tail in one fast run.

In `b98700b7`, `ChangeFeed::Merge` reacquired the ring mutex and signaled I/O before every whole-chunk or multi-frame decode with a ready prefix. `world` includes 4,000 whole-chunk requests, so this could split many 64-entry batches. Each signal can send a wake byte and schedule `FeedIo::Pull` to take the same ring mutex and drain a smaller prefix. The decode itself runs outside the mutex. The early wake therefore added opportunities for contention, scheduling and smaller socket writes before the sender could pick up more raw work. The archived runs contain neither wake counts nor socket batch sizes. They also changed producer selection to a heap and added timing hooks, so the stage data do not isolate the cost of each change. The sender now uses the scan and 64-entry-or-end-of-drain notification policy from `630b39cf`.

An ordinary watch wakes on publication and socket readiness (`FeedIo::WakePoll` and `FeedIo::Run`). Its progress deadline schedules notices during silence, and `FeedIo::WritePlain` offers any queued prefix as soon as the socket is eligible. The remaining 100–200 ms at `630b39cf` is consistent with a raw sender backlog, but those runs cannot establish that split. At about 100,000 requests/s this mix delivers about 72,000 changes/s, giving the single sender roughly 14 µs per change on average, including expansion of whole chunks. The sender samples the completed watermark from the clock and in-flight producer bounds, then drains that fixed cut in order before sampling again (`ChangeFeed::Watermark`, `ChangeFeed::Merge`, `ChangeFeed::Send`). Waiting for the next cut and waiting behind earlier entries in an eligible cut are distinct.

Use `--watch-stage-timing` with `--track-write-delivery` in spawn mode to measure the restored sender. Stage timing is independently selectable so a paired run can measure the probe's effect. The stages use the process steady clock and verified revisions.

| Reported stage | Measured interval |
| --- | --- |
| `send_to_write_reply` and `write_reply_to_observed` | From the write's socket send to its validated reply, then from that reply to the observed watch push. |
| `write_reply_to_decode` | Validated write reply to the sender picking up the raw write. Includes time waiting for the completed watermark and earlier decode work. |
| `write_reply_to_cut` | Validated write reply to the start of the merge drain that includes its revision. Includes waiting for the next sampled completed watermark and any earlier drain. |
| `cut_to_decode` | Start of that merge drain to this write's decode. Includes collection, producer selection, and work on earlier revisions in the same cut. |
| `wal_batch_flush` | Duration of an ordinary mutation's threshold append or synced WAL batch flush. Samples include only matched writes that ran the flush in the request. |
| `inline_checkpoint` | Duration of an ordinary mutation's inline checkpoint attempt, including time waiting for publication. Samples include only matched writes that reached the inline checkpoint. Relaxed tables on a spawned server checkpoint in the background, so pass `--foreground-relaxed-checkpoints` to sample this stage. |
| `version_clock_wait` | From a matched writer's entry to the ceiling-extension path until it obtains a token. Other writes contribute no sample. |
| `decode` and `encode` | Raw WAL replay and change expansion, then ordinary RESP encoding. |
| `encode_to_ring` | Encoded frame to ring insertion, including the ring lock and eviction. |
| `ring_to_queue` and `queue_to_socket` | Ring insertion to feed I/O queue admission, then to the write that accepts the complete frame. |
| `socket_to_recv` and `recv_to_observed` | Completion of the server write and its byte accounting to the recv supplying the push's final bytes, then to the parsed push. The first interval includes kernel buffering and reader scheduling. |

Overlapping operations can report negative intervals. Compare sample counts and distributions per stage. Stage percentiles do not add up to the end-to-end percentile. The stage split for the restored sender and verification of the 5 ms / 20 ms targets are pending.

Compare a matched pair of watched runs at the same rate, one with stage timing enabled. Inspect the cut intervals, the producer watermark sample, and the write-phase durations together.

```bash
tracked=(--server-mode spawn --port 0 --tests world --keyspace 2048 --clients 16 \
         --server-workers 16 --pipeline 1 --durability-mode relaxed --requests 200000 \
         --track-write-delivery --watch default:1 --watch-delivery measure --system-stats --report-cpu --output json)
"$AFTER_BUILD_DIR/chunkdb_server_bench" "${tracked[@]}" > watch-relaxed.json
"$AFTER_BUILD_DIR/chunkdb_server_bench" "${tracked[@]}" --watch-stage-timing > watch-relaxed.stages.json
jq '.results[0].watchers[0].write_delivery | {producer_cut, stages}' watch-relaxed.stages.json
```

The `630b39cf` commit-lag histogram returned the run maximum for every percentile above 100 ms. At `b98700b7`, bucket widths were 50 ms in the 400–800 ms range, giving medians of 450, 500, 650 and 800 ms in these runs. Commit lag now uses the same interpolation over sorted values as send lag. The report gives both the total observed count and the count used for the percentiles, since the latter is bounded by the benchmark request budget for each watch.

## Restored sender baseline at `bdb6239b`

Four tagged runs on a Ryzen 5 4600H with Linux and a Release build matched all 144,760–144,826 changes per run with zero resyncs.

| Requests/s | Send-to-receipt p50 (ms) | Send-to-receipt p99 (ms) | Revisions behind at end |
| ---: | ---: | ---: | ---: |
| 99,763 | 40.49 | 223.37 | 5,611 |
| 96,290 | 79.86 | 262.72 | 0 |
| 106,694 | 68.64 | 150.11 | 0 |
| 101,715 | 111.78 | 202.73 | 0 |

These runs used the relaxed command above with stage timing disabled. The only recorded stage split is the early-wake experiment. Collect the cut, decode, encode, queue, socket and reader stages on the restored sender at the same request rate before attributing the remaining delay to any of them.

## Relaxed commit publication

An ordinary writer copies the new frame from the per-chunk WAL batch before it can be flushed. Below the eight-update benchmark threshold, a write already commits with its frame still buffered. A writer that reaches the threshold holds its producer bound through the append because failure can still reject that write. The sender can drain only a completed revision prefix. It cannot skip this outstanding revision to deliver later ones.

The ordinary mutation path previously held the bound through an inline checkpoint even after the mutation was settled. A checkpoint can serialize and write a chunk image, sync files or wait for the checkpoint publication lock, holding back both its own revision and later commits on unrelated chunks. Captured relaxed mutations now publish the change and clear the producer bound after in-memory publication and before that I/O. The live sender still merges in revision order. Slot delivery waits for a persisted durable frontier, and a full frontier pass still drains buffered WAL and syncs the captured prefix.

`write_reply_to_cut` includes both time held by producer bounds and time the sender spends draining older cuts. `cut_to_decode` measures work within the eligible cut. The `producer_cut` summary records the number of sender samples, how often an active producer limited the sampled clock, and the two watermarks at the largest observed gap, before applying any maintenance bound. The first samples are retained up to the request count. Compare those values with the `wal_batch_flush` and `inline_checkpoint` durations to investigate write-path stalls. These summaries sample at merge boundaries and cannot attribute every delayed change to one writer. If threshold appends dominate, evaluate moving rejectable append preparation ahead of revision reservation while preserving rollback and ordered delivery.

## Full-rate relaxed comparison and delivery capacity

The comparative runs used a Ryzen 5 4600H with Linux and Release builds, `world` with a 2,048-key space, 16 clients and 16 server workers, pipeline 1, 200,000 requests and one tagged ordinary watch on `default`. Each build ran three times.

| Build | Requests/s | Send-to-receipt p50 (ms) | Send-to-receipt p99 (ms) |
| --- | ---: | ---: | ---: |
| Main `44a39641` | 90,087–97,395 | 109–164 | 190–268 |
| `ab22c636`, full-rate runs | 96,666–101,583 | 134–170 | 221–249 |
| `ab22c636`, lower-rate run | 45,201 | 12.8 | 57.0 |

Earlier publication did not reduce full-rate lag in these runs. The drop in lag at the lower request rate is consistent with a queue accumulating when commits arrive faster than one watch can observe them. These runs reported end-to-end latency. The stage split and the change rate sustained during the timed request window are pending for both sides of the batching comparison.

The sender decodes and encodes each ordinary change once, outside the ring lock. It now publishes up to 16 entries under one lock, flushing before the staged entries exceed the smaller of 64 KiB and one-eighth of the feed entry budget. A single larger change can publish on its own. The sender still finishes the same completed revision prefix and notifies every 64 publications or at the end of the drain. Encoding appends the epoch directly to the output string and reserves space for typical point writes without walking their rows. Feed I/O runs independently and takes a bounded prefix of shared wire bytes. Ordinary plain TCP can take up to 256 frames, capped by the platform scatter-write limit, and targets 64 KiB per pull. A single larger frame still uses its normal output share. Windows and TLS keep the 64-frame pull limit. Socket timing records completed frames as the write advances them, including when one call accepts more than 64 frames or leaves a partial frame.

Run the following on the build before batching and the build with batching, with stage timing on each. Use repeat runs with `--watch-stage-timing` omitted to compare probe overhead and check the latency targets. `changes_per_second_during_writes` is the number of matched changes observed during the timed request window divided by that window's length. A full-rate run with backlog at the end of this window estimates the achieved delivery ceiling under load. `changes_after_writes` counts the matched changes still to be observed at that boundary, and `changes_per_second_during_drain` divides that count by the time from the boundary to the last matched push. Track both rates, the end-to-end p50 and p99, the stage percentiles and their sample counts. Require zero resyncs and matching expected and observed change counts. Box 2 remains open until the full-rate run verifies 5 ms p50 and 20 ms p99.

```bash
tagged=(--server-mode spawn --port 0 --tests world --keyspace 2048 --clients 16 \
        --server-workers 16 --pipeline 1 --durability-mode relaxed --requests 200000 \
        --track-write-delivery --watch default:1 --watch-delivery measure --system-stats --report-cpu --output json)
"$BEFORE_BUILD_DIR/chunkdb_server_bench" "${tagged[@]}" --watch-stage-timing > watch-before.stages.json
"$AFTER_BUILD_DIR/chunkdb_server_bench" "${tagged[@]}" --watch-stage-timing > watch-after.stages.json
jq '.results[0] | {throughput_req_s, watch: (.watchers[0] | {changes, resyncs, write_delivery})}' \
   watch-before.stages.json watch-after.stages.json
```

For the historical batching comparison, use `bench/server_bench_lib.cpp`, `bench/server_bench_watch_delivery.hpp` and `include/chunkdb/server_bench.hpp` from `924bb2e4` on both builds. In the stage report, a growing `cut_to_decode` points to work queued behind previously eligible changes. Compare it with `write_reply_to_cut`, the producer cut and the write-phase durations to check whether writes still hold the cut. Compare `encode_to_ring`, `ring_to_queue`, `queue_to_socket`, `socket_to_recv` and `recv_to_observed` to locate downstream delay.

## Batched watch and a stalled writer at `924bb2e4`

The same tagged relaxed workload ended zero revisions behind in all three runs.

| Requests/s | Send-to-receipt p50 (ms) | Send-to-receipt p99 (ms) | Revisions behind at end |
| ---: | ---: | ---: | ---: |
| 101,877 | 16.1 | 40.7 | 0 |
| 90,779 | 47.4 | 287.8 | 0 |
| 40,099 | 230.0 | 370.6 | 0 |

The 40,099 requests/s run had a write stall. Catch-up by the end of the requests can coexist with a long wait earlier in the run. A stage-timed fast run and a stage-timed stall run are pending. The supplied totals cannot distinguish a held producer cut, prior eligible work in the sender, or a stall before the write reply itself.

A writer publishes its producer bound before attempting its reservation. If a concurrent writer takes the remaining token first, the waiting writer can still advertise the older bound while the next durable ceiling is synced. The old bound keeps the completed cut below a revision the concurrent writer may already have committed and replied to. When a reservation reaches the ceiling path, it now advances that producer's bound to the earliest token it can still take, then wakes the sender and completion waiters. The sender samples the clock before the bounds. The waiting producer can only acquire the candidate or a later revision, and the successful reservation still requires a durable ceiling above it. A genuine in-flight revision held during a rejectable WAL append still limits the cut.

Repeat the full-rate command on `924bb2e4` and the updated build. Keep one fast trial and one trial with a write stall when it reproduces. Use the request maximum and `requests_over_100ms` to identify a stall. Compare `send_to_write_reply` and `write_reply_to_cut` with `cut_to_decode`, the producer-cut summary, and the individual write phases. The new `version_clock_wait` phase is available on the updated build. Both builds have the aggregate `engine_version_clock_wait_s` counter.

```bash
tagged=(--server-mode spawn --port 0 --tests world --keyspace 2048 --clients 16 \
        --server-workers 16 --pipeline 1 --durability-mode relaxed --requests 200000 \
        --track-write-delivery --watch default:1 --watch-delivery measure --system-stats --report-cpu --output json)
"$BASELINE_BUILD_DIR/chunkdb_server_bench" "${tagged[@]}" --watch-stage-timing > baseline-stages.json
"$AFTER_BUILD_DIR/chunkdb_server_bench" "${tagged[@]}" --watch-stage-timing > updated-stages.json
jq '.results[0] | {throughput_req_s, latency_ms, system, watch: .watchers[0]}' \
   baseline-stages.json updated-stages.json
```

## Delivery rates at `517b304b`

Four repeats of the tagged relaxed `world` workload used the same settings as the batching comparison.

| Requests/s | Send-to-receipt p50 (ms) | Send-to-receipt p99 (ms) |
| ---: | ---: | ---: |
| 98,408 | 7.4 | 61.9 |
| 107,015 | 160.7 | 241.7 |
| 107,496 | 243.0 | 312.0 |
| 35,701 (write stall) | 80.0 | 171.6 |

The jump between 98,408 and 107,015 requests/s is consistent with queueing near delivery capacity for this workload. Request rate includes reads and no-op writes, so use the matched change counts and observation rates to estimate capacity. These four runs did not supply per-thread CPU or stage samples. The 80 ms median in the stalled run could include the tagged request waiting before it commits, or the watch waiting behind another write that has a reserved revision. A threshold append still holds that revision through WAL open, append and any failure repair. The ceiling fix removes an earlier, conservative bound when a writer is still waiting for a token.

The sender already encodes one shared RESP frame outside the ring lock. Live WAL replay now keeps the usual payload and presence spans in two inline entries, using a vector when more spans must be applied in record order. The benchmark reader still verifies RESP framing, depth and size limits for every value, but consumes the contents of ordinary before/after rows without copying bulk values or retaining their subtrees. It keeps the position, tag, and row types used for delivery validation.

On Linux, the benchmark samples the sender, feed I/O and reader CPU clocks. In the `system` object, `watch_sender_cpu_s`, `watch_feed_io_cpu_s` and `watch_reader_cpu_s` cover the timed requests. The corresponding `*_through_drain_cpu_s` fields cover the requests and catch-up through the write frontier. Divide each CPU value by `duration_s` or `system.watch_through_drain_s` for its own window. A thread first encountered after launch uses its first CPU sample as the start. Unavailable samples are omitted. Compare these fractions with `cut_to_decode` for eligible sender work, `ring_to_queue` and `queue_to_socket` for feed I/O, and `socket_to_recv` and `recv_to_observed` for the transport and reader. For a stall, compare `send_to_write_reply` and `write_reply_to_cut` with the producer cut and the maxima of `version_clock_wait`, `wal_batch_flush` and `inline_checkpoint`. A single slow operation can stall later revisions while its own phase p99 stays low.

Use the `tagged` arguments above on `517b304b` and the updated build. Apply the CPU and stage reporting changes to the baseline to obtain the same counters there. Keep reports for the run near 98,000 requests/s, the runs above 107,000 requests/s and a stalled run if it reproduces. Also collect runs without stage timing for the latency gate so probe overhead does not determine the gate result.

```bash
"$BASELINE_BUILD_DIR/chunkdb_server_bench" "${tagged[@]}" --watch-stage-timing > capacity-before.json
"$AFTER_BUILD_DIR/chunkdb_server_bench" "${tagged[@]}" --watch-stage-timing > capacity-after.json
jq '.results[0] | {duration_s, throughput_req_s, latency_ms, system, watch: .watchers[0]}' \
   capacity-before.json capacity-after.json
```

## Ordinary watch delivery under load

At 107,000 requests/s the tagged mix produces roughly 77,000 distinct changes/s, leaving the sender about 13 µs per change on average. The 4,000 whole-chunk requests in a 200,000-request run can change up to 1,024,000 blocks. Each changed block previously required owned before and after value vectors for present rows. A `bits(16)` value also passed through a 16-character digit string before being packed back into two wire bytes. Reusing a decoded row still copied the owning values, and eviction could free hundreds of rows under the ring lock.

For a single-frame change with one byte-aligned fixed-width column up to 64 bits, the ordinary sender can retain the changed block indexes and their validated value bytes. Point changes store one block inline. The sender encodes one shared RESP frame, using the existing WAL replay and coordinate rules. A typed reader or projection expands the rows once outside the ring lock. The ring charges space for both forms before publication. Small budgets can retain the typed form alone.

The sender carries pending notifications across completed cuts while another scan is already due and the current cut made progress. It wakes readers after 64 publications and flushes the tail before waiting. Plain TCP offers the fitting prefix of shared frames directly to the socket. Only an unsent suffix needs queue entries. The ordinary watch reader in the benchmark validates change rows while consuming them, including their types, framing and resource limits.

The benchmark samples the request end and the reader's revision under the same lock as receipt timestamps. For a tracked watch that is already current, the through-drain counters reuse the request-end samples. Otherwise the reader samples them on the first push reaching the completed write frontier. The wall time for this window is `duration_s + catch_up_s`.

## Fsync-wal slot frontier

The old worker checked frontier work on its ACK and retention schedule. With the default `--slot-sync-ms` of 100 ms, a commit arriving just after the cut waited nearly 100 ms plus the next pass's storage and scheduling time. Ordinary watches do not use this frontier. The separate 100 ms catch-up scheduler sweep handles deferred work. A published frontier signals the slot worker immediately.

For native fsync-wal tables with the default interval, the frontier now has its own 5 ms interval after each completed pass. ACK checks and retention run every 100 ms on the same worker. After the initial pass, completed writes already have their native WAL batches flushed, so a periodic pass skips the resident-chunk walk. It takes the completed producer cut, syncs outstanding tracked artifacts, and waits for overlapping WAL boundary work. Once the cut is durable, the worker releases the WAL-boundary lock and, on Windows, the checkpoint publication mutex, before replacing and syncing the slot file. A strict checkpoint or a later rollback boundary preserves the certified prefix. A pass with no advance after the initial sync does no storage work. An explicit interval schedules the full pass directly. The pending frontier deadline survives a same-store worker restart. An active slot can cause more frequent slot-record file and directory syncs.

Measure fsync-wal with an actual slot. Use native WAL tables, because tables with `shared_durability_log` keep the 100 ms default interval. The tagged slot benchmark matches each received change by write tag and revision and reports the send-to-receipt percentiles. The 5 ms interval starts after each pass. A prior slot-record sync or a retention scan on the same worker can add delay. The under-10 ms p50 and its write rate still need a paired measurement under load.

```bash
"$AFTER_BUILD_DIR/chunkdb_server_bench" --server-mode spawn --port 0 --tests world \
  --keyspace 2048 --clients 16 --server-workers 16 --pipeline 1 \
  --durability-mode fsync-wal --no-shared-durability-log --requests 5000 --watch default:1:slots \
  --watch-delivery measure --track-write-delivery --system-stats --report-cpu --output json > watch-fsync-wal.slot.json
```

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
bash scripts/bench/check_watch_lag.sh "$AFTER_BUILD_DIR/chunkdb_server_bench" relaxed "$RELAXED_MIN_REQ_S" watch-relaxed
bash scripts/bench/check_watch_lag.sh "$AFTER_BUILD_DIR/chunkdb_server_bench" fsync-wal "$FSYNC_WAL_MIN_REQ_S" watch-fsync-wal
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

Retain both reports and the calibrated minimum rate across the comparison. Compare watch CPU seconds per change, request rate, first catch-up to the write frontier, delivery counts, resyncs and send-to-receipt p50 and p99. Commit-to-receipt lag is a separate diagnostic for a wall-clock build on the same host. Tagging adds request and feed metadata, so the tagged measurements use tagged controls.

For the paired fsync-wal measurement, use the external server setup above with `--durability fsync-wal --no-shared-durability-log` on both builds. Leave the slot interval unspecified to compare the defaults. Create the same table on each fresh directory with `write_tags` and `feed_slots` enabled. Use the same updated benchmark driver on each server. Set `SAMPLE` to `control` or `slot`, restart with a fresh directory for each trial, and alternate build order between repetitions.

```bash
case "$SAMPLE" in
  control) watch_args=() ;;
  slot) watch_args=(--watch default:1:slots --watch-delivery measure) ;;
esac
"$AFTER_BUILD_DIR/chunkdb_server_bench" --server-mode external --host 127.0.0.1 --port 4242 \
  --tests world --keyspace 2048 --clients 16 --pipeline 1 --requests 5000 \
  --track-write-delivery --report-cpu --output json "${watch_args[@]}" > "$SIDE.$SAMPLE.json"
jq '.results[0] | {throughput_req_s, watch: (.watchers[0] | {changes, resyncs, write_delivery})}' "$SIDE.$SAMPLE.json"
```
