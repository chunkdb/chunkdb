# Protocol benchmark

After [configuring a source build](../docs/INSTALL.md#build-from-source), build the benchmark targets used by the examples on this page:

```sh
cmake --build build --config Release --target chunkdb_server_bench chunkdb_bench \
  chunkdb_large_world_bench chunkdb_maintenance_bench
```

Run a local protocol benchmark:

```sh
./build/chunkdb_server_bench --server-mode spawn --port 0 --tests ping,set,get --requests 5000
```

`chunkdb_server_bench --help` lists workload, connection and reporting options.
Spawned-server reports include `chunk_lock_mode`, a boolean `failpoints` for compiled-in test failure injection, and `commit_time_mode` (`wall-clock` or `constant`). For an external server, the two modes are `"unknown"` and `failpoints` is `null`.
`--password-file` reads a password from the first line, accepting LF or CRLF endings and requiring a nonempty value.

- With `--server-mode spawn`, `--chunk-blocks N` (1–1024, default 16) sets both chunk dimensions of `default`, and `--block-bits M` (1–65535, default 16) sets the width of its single `bits(M)` column.
- The fixed chunk payload, `ceil(N * N * M / 8)` bytes, must fit in 64 MiB.
- `--create-default` creates a `bits(16)` table with 16 × 16 chunks on a fresh external server before the timed workloads.
- `--request-gap-ms N` puts a gap of at least N milliseconds between each client's validated reply and next depth-one request. The gap counts toward wall time and falls outside the latency sample.
- `--request-rate N` sends N requests per second in all, spread evenly over the clients at pipeline depth one. A late request does not move the later ones, so the run keeps the rate as long as the server does.
- An external `chunks://` URI uses TLS 1.3 and requires `--tls-ca-file PEM` to verify the certificate and endpoint name. Use depth one without burst, receive spin, watches or takeover.
- In spawn mode, a `SET BLOCK` write uses a packed binary parameter when the inline bits literal would exceed the request-line limit.
- `--server-recv-spin-us N` (spawn mode, Linux and macOS) and `--client-recv-spin-us N` set the receive spin from 0 to 200 microseconds, default 0. Client spin needs pipeline depth one without burst. Either option adds the `--report-cpu` fields.
- `--pipeline-burst` sends up to `--pipeline` requests in one batch before it reads the replies.
- `--with none|version|schema|both` defaults to `none`; GET BLOCK gets selected metadata, GET AREA gets schema metadata with `schema` or `both`, and GET CHUNK stays unchanged.
- `--watch <table>[:N][:slots]` starts N subscriptions (default 1) after each untimed grid fill and consumes pushes through UNWATCH completion. With `slots`, each subscription creates a uniquely named durable slot, acknowledges what it reads, and counts its initial schema push in `watch_other`. A fresh connection drops the slots after the watchers close.
- Slot watches use `IF EPOCH` for creation and cleanup. External servers must support the clause. If creation is unconfirmed or the table identity cannot be verified during cleanup, the benchmark fails and reports the table, epoch, and slot.
- `--watch-mode ordinary|progress|filtered|chunks` defaults to `ordinary`; other modes require `--watch default`.
- `ordinary` delivers mutations, `progress` excludes workload positions with AREA -1 -1 TO -1 -1, `filtered` selects chunk 0,0 and column bits with NO BEFORE, and `chunks` delivers whole chunk forms.
- `--watch-delivery strict|measure` defaults to `strict`, where a resync or a drain longer than `--io-timeout-ms` fails the run; `measure` requires `--watch` and is meant for measuring many subscribers.
- `--slot-create-timeout-ms N` bounds the CREATE SLOT reply in `measure` mode (default 600000); the first slot on a table checkpoints every chunk with WAL data before it replies, outside the timed window.
- `--tests takeover --clients 1 --pipeline 1` measures idle connect→HELLO→WATCH TAKEOVER→old-owner closure cycles and requires no watch or read metadata.
- Takeover performs no mutations or ACKs; initial slot creation/ownership and final UNWATCH/DROP are excluded from its timing and request counts.
- `--failed-logins N` requires `--user` and starts N clients once every measured client has logged in; each logs in as that user with a wrong password, one login after another, until the measured clients finish, and makes at least one attempt.
- The server delays each failure and ban reply (see [protocol](../docs/protocol/transport-and-greeting.md)), so the measured latencies show whether those held replies slow logged-in clients; the failures ban the bench's address, and the next scenario starts after the ban ends.
- Results add `failed_logins`, the failure and ban replies received, and the report adds `failed_login_clients`; takeover does not take the option.
- `--idle-connections N` opens N more connections before each scenario, logs each in like a measured client, and keeps them silent until the scenario ends; spawn mode then raises the server's idle connection timeout to its maximum, and an external server's `--idle-connection-timeout-ms` must outlast the run.
- The bench holds both ends of each idle connection against a spawned server, so its descriptor limit must exceed twice N plus the measured clients; the report adds `idle_connections`, and takeover does not take the option.

Ordinary throughput includes worker creation, connection and HELLO, but excludes fill, watch setup and final draining.
Ordinary latency starts after sending a request and ends after validating its reply; takeover latency covers a whole ownership cycle.
`watch_duration_s` starts after WATCH acceptance and ends when the watch reader validates the UNWATCH reply. Slot cleanup follows the measured watch window. `watch_bytes` covers the same interval including the UNWATCH reply.

Report-only results add `response_bytes`, `metadata_envelopes`, `watch_bytes`, `watch_changes`, `watch_progress`, `watch_chunks`, `watch_other` and `watch_duration_s`.
`metadata_envelopes` counts wrapped reads, while watch event counters count fully consumed push frames; watch counters and `watch_bytes` add up all watches, and `watch_duration_s` is the longest watch's.
Metadata, watches or `--track-write-delivery` also add `enabled_config` with `report_only`, `with`, `watch` and `watch_mode`.
In `measure` mode, `enabled_config` adds `watch_delivery`, and each result adds `watchers`, one entry per watch with `index`, `slot`, `events`, `changes`, `chunks`, `progress`, `other`, `resyncs`, `bytes`, `lag_revisions_at_end`, `catch_up_s` and `slot_create_ms`.
An ordinary watch that falls behind its share of the feed buffer gets a resync and skips the changes before it; `resyncs` counts those, so `changes` can be lower than the writes.
A drain in `measure` mode waits while pushes arrive and fails after `--io-timeout-ms` without one. Slot catch-up includes the wait for the table worker to publish its [durable frontier](../docs/durability/slot-handoffs.md#durable-slot-frontier).
`lag_revisions_at_end` is the write frontier minus the watch position sampled after the request workers finish. `catch_up_s` measures how long it took the watch to first reach that frontier after the workers finished. Lag counts revision numbers, including gaps.
For ordinary, unfiltered watches without a slot, commit lag measures the time from the server commit timestamp to watch validation. Use a wall-clock build and run client and server on the same host. Pushes with a missing, zero or future timestamp do not count toward `commit_lag_samples`. The first `--requests` samples of each watch (at least one) are retained for exact percentiles using the same interpolation as send lag. `commit_lag_percentile_samples` reports how many values contributed to p50 and p99 if the run had additional changes.
`--track-write-delivery` tags timed writes in pipeline-depth-one runs. Use it with one unfiltered subscription, `--watch default --watch-delivery measure` or `--watch default:1:slots --watch-delivery measure`, or without a watch for a matched rate control. The spawned server uses a fresh store with write tags enabled by default. For an external run, use a dedicated `default` table with `write_tags` enabled. A slot run also needs `feed_slots` enabled on the table.
Each tracked watch adds `write_delivery` with `expected_changes`, `matched_changes`, `send_lag_samples`, `send_lag_p50_ms` and `send_lag_p99_ms`. The expected count uses distinct successful write reply revisions above the watch's starting position, so repeated versions from no-ops count once. A push must match both the request tag and its reply revision. The latency starts immediately before the tagged request's socket send and ends when the benchmark processes the push. The tracking records are bounded by `--requests` and use the benchmark's steady clock.
The same report counts matched pushes observed in the timed request window (`changes_during_writes`) and during catch-up (`changes_after_writes`). `changes_per_second_during_writes` uses the timed request window as its denominator. `changes_per_second_during_drain` uses the time from the end of that window to the last matched push, and reports zero if every matched push arrived within the window.
In spawn mode, add `--watch-stage-timing` to a tracked ordinary watch without a slot for `write_delivery.stages`. It reports sample counts, p50, p99 and the maximum in microseconds for write reply, the sender's completed revision cut, decode, push encoding, ring publication, feed I/O queueing, socket write, socket receive, and push observation. Stage values can be negative where operations overlap. Use the stage sample counts to check coverage and compare with a run without stage timing to check its cost.
Matched writes that wait for a version-clock ceiling, run a WAL batch flush or run an inline checkpoint also report those durations. Relaxed inline checkpoints need `--foreground-relaxed-checkpoints`. `write_delivery.producer_cut` counts sampled cuts and producer-limited cuts and reports the clock and producer watermarks at the largest sampled revision gap.
The [single-subscriber lag budget](../CONTRIBUTING.md#single-subscriber-lag) checks these measurements at full write rate. It prints a JSON summary on both success and failure with the control and watched request rates, matched changes, delivery rate during writes, remaining changes, resync count, send lag p50 and p99, catch-up time and `passed`.
Takeover adds `report_only`, `ownership_cycles`, `ownership_cycles_s`, `latency_unit="ownership_cycle"` and `acks_sent=0`; `throughput_req_s` counts HELLO/WATCH requests plus AUTH when logging in, and `throughput_blocks_s` is zero.
Compare matching workload settings and retain absolute requests/s, blocks/s and p50/p99 with the run count and configuration.

`--system-stats` adds `system` to each result except takeover, using snapshots taken before the measured client threads start and after they join.
`window_s` is the elapsed time between completion of the two snapshots.
A spawned run also reports `server_close_s`, the time from stopping the server until its store closes.
If a measured client fails, the benchmark prints the collected system counters with the error on stderr and exits with status 1.
`process_*` comes from `getrusage` on POSIX and includes byte counters from `/proc/self/io` on Linux.
On Linux, `threads_*` sums the benchmark process's threads alive at both snapshots, with off-CPU time including idle waits and `threads_blkio_s` requiring `kernel.task_delayacct=1`.
The `maintenance_threads_*` subset reports the count, CPU and runnable wait time of named shared maintenance workers observed at both snapshots.
Process and thread counters include the server in spawn mode and cover the benchmark client process in external mode.
On Linux, `machine_cpu_*`, `psi_*`, `vm_*`, `mem_*` and `disk_<device>_*` cover the host running the benchmark, with disk counters reported for devices with activity in the window.
`engine_*` covers the spawned store's checkpoints, evictions, WAL batch flushes and barriers, completed foreground and background version clock ceiling writes and their time, and the time each writer spent obtaining a ceiling at the limit, including failed attempts.
`engine_wal_writes_per_flush` divides the completed `SET BLOCK` and `SET CHUNK` requests by the change in `engine_wal_batch_flushes` during the same window. This counts successful no-op writes as requests and uses logical WAL batch flushes as the denominator. Linux device cache flushes are reported separately as `disk_<device>_flushes`. The ratio is omitted if the run is incomplete, engine counters are unavailable or no WAL batches were flushed.
`engine_wal_changed_writes_per_sync` divides the mutations whose ordinary WAL batches reached durability (`engine_wal_batch_synced_updates`) by their durability operations (`engine_wal_batch_syncs`). One operation covers a native WAL file sync and any required new-file directory sync, or one shared redo group containing an ordinary write. The counters exclude coverage-only groups, unsynced appends, barriers syncing previously appended WAL bytes, transaction appends and checkpoint image syncs. No-op requests contribute no mutations. The ratio is omitted when engine counters are unavailable or no counted sync completed.

Spawned benchmarks use the server's WAL default. Eligible `fsync-wal` tables use the shared log. Pass `--shared-durability-log` to select it explicitly or `--no-shared-durability-log` for a native WAL control. `--shared-durability-segment-bytes` changes the segment target from 16 MiB. With `--system-stats`, add `--wal-durability-timing` to report successful ordinary sync calls and total sync time, plus shared groups, writes, append time, queue wait, bytes and rotations. Use separate runs for these diagnostics so the timing clock reads stay outside the throughput comparison. [Counter definitions and paired commands](../docs/design/WAL_FLUSH_SHARING.md#remeasurement)

Spawned runs with `--system-stats` time checkpoint attempts using `engine_inline_checkpoint_s` and `engine_background_checkpoint_s`. The latter counts work using the maintenance checkpoint path. `engine_background_checkpoint_attempts` counts attempts when they start and `engine_background_checkpoints` counts successful completions. `engine_checkpoint_publish_wait_s` is the time those attempts spent acquiring the publication lock.
`engine_wal_batch_flush_s` measures nonempty batch drains and includes `engine_wal_batch_append_s`, which covers writing and flushing bytes through stdio or the Windows file stream before any requested durability sync. Times sum across threads, include failed attempts and are charged when each phase ends.
`requests_over_100ms` counts requests of 100 ms or more, and `requests_over_100ms_s` sums their latencies.
`sampler_max_gap_ms` is the longest interval between wakes of a 10 ms timer thread, including the intervals from the initial snapshot to its first wake and from its last wake to the end of sampling.

`--report-cpu` adds `cpu_s` and `context_switches` for the benchmark process during each timed scenario, including the spawned server in spawn mode.
The process window covers measured worker launch through join, or the timed ownership cycles in takeover.
`client_cpu_s` covers measured workers through validation of their final replies, or the benchmark thread during takeover cycles.
`watch_cpu_s` covers watch-reader threads from their start after WATCH acceptance through UNWATCH completion, including any drain after the timed scenario.
`watch_drain_process_s` measures process CPU from measured worker join through the watch drain. In spawn mode, both process CPU windows include the server and benchmark threads.
On Linux, combining `--report-cpu --system-stats --watch-stage-timing` adds `watch_sender_cpu_s`, `watch_feed_io_cpu_s` and `watch_reader_cpu_s` under `system` for the timed request window. The corresponding `*_through_drain_cpu_s` counters cover requests through watch catch-up, with `watch_through_drain_s` giving the wall time for that window. Unavailable thread samples are omitted.
Slot runs with `--system-stats --watch-delivery measure` report per-watch reader readiness, parsing and ACK timings. Spawned runs also report the server's replay, credit, scheduling and socket counters for each slot. Server counters prefixed with `drain_` start at the end of the timed write or read phase and continue through UNWATCH.
Unavailable counter samples contribute zero, including `context_switches` on Windows. The drain field appears when the process CPU sampler measured both ends of that window.
The process total includes benchmark overhead and any failed-login client work during the timed window.
When both flags are enabled, the CPU fields stay at the result's top level, and process CPU includes the `--system-stats` sampler's work during that window.

See [artifact formats](artifacts/README.md) for stored results.

### Relaxed world latency budget

Run on the paired benchmark machine with `TMPDIR` on the filesystem being measured. Start with an identical-binary noise floor, then compare the two builds with the same window and profile settings. The comparator saves the raw reports and fails if any candidate run exceeds 100 ms. The noise floor applies that limit to both sides and is retained even if it exceeds the limit.

```bash
export TMPDIR=/path/on/benchmark-volume
build/chunkdb_budget_compare before/build before/build --noise-floor --window-id WINDOW \
  --profiles relaxed-world-tail,relaxed-world-sustained --runs 12 --json noise.json
build/chunkdb_budget_compare before/build after/build --noise-reference noise.json --window-id WINDOW \
  --profiles relaxed-world-tail,relaxed-world-sustained --runs 12 --json latency.json --markdown latency.md
```

`relaxed-world-tail` reproduces the 200,000-request workload. `relaxed-world-sustained` runs 1,600,000 requests to cross the candidate's first reserved ceiling after warm-up. Both use 16 clients and workers, and the sustained profile requires a completed revision extension inside each measured window.

The spawned server uses background checkpoints by default for relaxed tables. On the world workload, check that `engine_inline_checkpoint_s` is near zero, and use `engine_background_checkpoint_s` and `engine_background_checkpoints` to track moved work. Repeat the same command with `--foreground-relaxed-checkpoints` on the same build to isolate scheduling. The report records the selected policy as `background_relaxed_checkpoints`.

For diagnosis, capture every request with the command below. `slow_request_storage` reports the operation and the pre-execution, execution and reply phases for sampled requests of at least 100 ms. The execution breakdown charges nested storage phases only once. A server stage can begin before the client's send returns, so that cross-thread interval is signed. `storage_phase_totals_us` sums each storage phase across all execution samples, including requests under 100 ms.

```bash
build/chunkdb_server_bench --server-mode spawn --port 0 --tests world --keyspace 2048 \
  --clients 16 --server-workers 16 --pipeline 1 --durability-mode relaxed \
  --requests 200000 --system-stats --report-cpu --request-timing 1 --output json
```

To isolate scheduling cost, alternate the same binary with and without `--foreground-relaxed-checkpoints`. Use the same seeds and omit `--request-timing` and `--system-stats` for the throughput pairs. Repeat separately with system stats for worker CPU, then with identical request sampling for storage lock waits.

## WAL archive

When WAL archiving is enabled, JSON reports include `archive_enabled` and `archive_interval_ms`.

`chunkdb_server_bench --server-mode spawn --port 0 --archive-dir NEW_PATH` measures the same workloads while the spawned server archives sealed WAL segments to `NEW_PATH` every `--archive-interval-ms` (1000 by default).
Compare it with the same command without `--archive-dir`, with matching `--durability-mode`, clients and requests.

## Variable growth after a transaction

Measure variable buffer growth with a plain `SET BLOCK` after a transaction has installed a variable section.

Use relaxed durability. Before timing each trial, create a table with `CHUNK 1 x 1` and columns `n u8, note text(4096) NULL`. Seed fresh chunks with `note = 'x'`, then change each sampled note to `'y'` in transactions within the written-chunk limit. Keep the sampled chunks resident.

Time one ordinary `SET BLOCK` per sampled chunk that replaces the note with a 4096-byte value, and validate every reply. Each sampled write grows the encoded variable buffer. Repeat with the same coordinates and settings. Report requests/s, p50 and p99 latency, and the repeat count.

After a rebase, that growth updates the buffer policy's byte bookkeeping and takes atomic references when allocating and when freeing a policy-backed buffer. The transaction account has already been released.

## Local benchmarks

`chunkdb_bench`, `chunkdb_large_world_bench` and `chunkdb_chunk_map_bench` create a private workspace under `--data-dir PATH`, which defaults to the system temporary directory. On POSIX the parent must be owned by the running user or root, and a parent writable by other users must have the sticky bit. Windows workspaces use a protected owner-only ACL.

Run `./build/chunkdb_bench --ops 20000` for direct storage scenarios. To measure steady-state sparse writes, run:

```sh
./build/chunkdb_large_world_bench --scenario sparse-writes --cache 16384 --chunks 5000 \
  --threads 1 --repeats 5 --durability relaxed
```

The cache fill is outside the measured window. Compare `ops_s`, `ms_per_eviction`, and the actual eviction count across runs with the same cache, chunk, thread, and durability settings. Use `--scenario scan-pages` for per-page scan latency. The other scenarios are `chunkscan`, `evict-load` and `flush`; `--help` describes each one's settings.

Each store directory is checked and cleaned independently. The outer workspace is removed only when empty, so a replaced run directory is preserved. Pass `--keep-data` to retain the workspace at the reported path. `chunkdb_bench` places the raw and typed stores inside that workspace.

Large-world repeats close their stores before cleanup, after the measured work. In `sparse-writes`, `--close-store` includes the close time in the report.

For `chunkdb_large_world_bench --scenario sparse-writes`, `--system-stats` supports up to 1024 writers and prints one `sparse_system` line per repeat and phase to stderr. Match `phase=warmup` and `phase=write` by `run` to the same stdout row. The diagnostics use the process, host, sampler and engine counters described above, plus eviction probe, recency skip, candidate refill and no-progress deltas. Store open, close and workspace cleanup are outside both windows.

On Linux, every writer samples itself at both boundaries of its write loop. `writer_cpu_s` sums thread CPU-clock time for the writers counted in `writers_measured`. When scheduler accounting is enabled and readable at both boundaries for all sampled writers, `writer_runqueue_s` and `writer_off_cpu_s` report runnable delay and the remaining elapsed sample time after subtracting CPU time and runnable delay. `writer_sampling_skew_ms` reports the longest boundary sample across those writers, including time spent reading counters. A long sample can affect the residual. `writer_blkio_s` is available with task delay accounting and can overlap off-CPU time. Unavailable writer counters are omitted. The inherited `threads_*` totals cover threads present at both process snapshots. On other platforms use the available process and engine counters.

The sampler and writer boundary reads add overhead to an instrumented run. Keep uninstrumented repeats for the throughput record.

In `sparse-writes`, `wal_streams_after_warmup` counts the pooled WAL streams open at the warm-up boundary. Use `--max-open-wal-streams N` to change the pool cap for this scenario. Large-world CSV output sends diagnostics to stderr.

On Linux, `--profile-warmup` writes a baseline and warm profile as `HEAPPROFILE.run-N.baseline.heap` and `HEAPPROFILE.run-N.warm.heap` using the configured `HEAPPROFILE` prefix and preloaded gperftools `libtcmalloc`. `--warmup-memory-details` reports anonymous, file-backed and shared RSS on stderr. With the stock glibc allocator, `--trim-warmup` adds an RSS sample after asking glibc to return free heap pages. [Paired measurement commands](../docs/design/RESIDENT_CHUNK_MEMORY.md#reproduce-and-attribute)

### Resident chunk heap

Build the counting executable from the same large-world benchmark source. The stock `chunkdb_large_world_bench` target uses the regular allocator for timing and RSS runs.

```sh
cmake -S . -B build-bench -DCMAKE_BUILD_TYPE=Release -DCHUNKDB_BUILD_TESTS=OFF -DCHUNKDB_WITH_TLS=OFF
cmake --build build-bench --target chunkdb_large_world_heap_bench
./build-bench/chunkdb_large_world_heap_bench --scenario sparse-writes --heap-accounting \
  --cache 16384 --repeats 1 --durability relaxed --data-dir "$EXT4_PARENT"
./build-bench/chunkdb_large_world_heap_bench --scenario sparse-writes --heap-accounting \
  --cache 16384 --repeats 1 --durability fsync-wal --data-dir "$EXT4_PARENT"
```

Set `EXT4_PARENT` to the same existing writable directory on the measured filesystem for both commands. Use the same descriptor limit. Repeat the fsync-wal run with `--max-open-wal-streams 1` to see how much of the measured heap follows the stream cap.

`--heap-accounting` fills the cache with one sparse write per chunk on the caller thread. Each repeat emits one JSON object on stdout with `baseline` after opening an empty store, `after_load` after loading `--cache N` chunks, and `after_checkpoint` after checkpointing each of those chunks with the store still open. Each sample includes the resident chunk, open WAL stream and completed checkpoint counts. The flag replaces the timed write window and its output options. It rejects `--chunks`, `--threads` and `--trim-warmup`. Logs go to stderr.

`live_heap_bytes` sums the requested sizes of live C++ `operator new` allocations originating on the workload thread during the heap runs. `live_allocations` counts those outstanding allocations and `total_allocations` counts successful allocations since the benchmark began counting, across all repeats. A free on any thread removes the tracked allocation from the live counters. Allocations originating on background threads, such as writer heartbeat refreshes, are excluded.

`live_heap_bytes_per_chunk` subtracts the baseline live bytes and divides by the sample's resident chunk count. The baseline ratio is `null` because the cache is empty. Checkpoint ratios still use the empty-store baseline.

Each sample also includes `by_tag` with the same heap counters. `wal_path` covers allocations made by `ChunkWalPath` and overflow storage for long native flush paths. `wal_stream_pool` covers pooled stream objects and their map and LRU storage, and `wal_parent_cache` covers the WAL parent-directory sets. `other` covers all remaining C++ allocations. The per-chunk value for each tag subtracts that tag's own baseline. The tags are compiled into the heap benchmark alone.

The counters exclude allocator bookkeeping, freed heap pages, file mappings and direct C allocations such as POSIX stdio buffers. Use the stock benchmark's RSS and external profiles to account for those costs. [Resident chunk memory inventory](../docs/design/RESIDENT_CHUNK_MEMORY.md#retained-bytes-in-the-sparse-write-workload)

Latency percentiles use linear interpolation between sorted samples at rank `(n - 1) * p / 100`.

`chunkdb_chunk_map_bench` times the in-memory chunk lookups of point reads and writes, and `chunkdb_crc32_bench` times the checksum. Both list their options with `--help`.

`chunkdb_compression_bench` accepts raw states up to 64 MiB and at most 8,388,608 iterations. The iteration limit bounds both latency sample buffers to 128 MiB together.

## Shared maintenance

`chunkdb_maintenance_bench --data-dir NEW_PATH` runs separate 1, 100 and 1,000 table cases with background maintenance enabled.
`--tables N` selects one case, `--requests N` sets its write count, and `--maintenance-workers N` sets the shared pool size.
`--flushes N` sets the number of timed barriers after one write to every table and of timed barriers with nothing to sync.
`--background-maintenance off` measures the standalone driver's foreground checkpoint configuration. Its barriers still use the pool.
The defaults are 200,000 writes, 20 flushes and two workers.
Record the hardware, operating system and `chunkdb_maintenance_bench` command. Run one `--tables` case per process to measure each case's memory use independently.
The executable creates only a new data-directory path and leaves its data for inspection.

Each JSON row records the request count, write duration, writes per second and the duration in milliseconds of the first catalog WAL barrier after the write window.
`write_checkpoints` counts the checkpoints finished in the write window, and `write_inline_checkpoints` those not run on a maintenance worker.
It also records p50, p99 and maximum milliseconds of the dirty and idle barriers.
Linux rows also report process threads and resident bytes after the write window, and threads and peak resident bytes after the barriers; other platforms report `null` for those counters.
Table creation, initial population and the initial barrier are outside the measured windows.
