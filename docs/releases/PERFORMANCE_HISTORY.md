# Performance measurement archive

These figures describe the recorded builds and configurations. The current method and release measurement status are on the [2.0 performance page](../PERFORMANCE.md).

## Benchmark Scope

`chunkdb` benchmarks are designed to characterize behavior under the engine's own workload model:
- chunk/grid-oriented data layout
- point block updates/lookups
- full-chunk reads (text and binary)
- fixed-width bit-packed block payloads
- explicit durability mode context

This suite is intended for transparency and reproducibility of `chunkdb` behavior, not for broad winner/loser rankings across unrelated database categories.

## Benchmark Executables

1. Protocol benchmark (primary public path): `chunkdb_server_bench`
2. Storage benchmark (internal engine path): `chunkdb_bench`
3. Large-world / sparse-write benchmark (internal engine path):
   `chunkdb_large_world_bench` — measures the steady-state cost of one cache
   eviction with a pre-filled cache, see
   [Sparse / Large-World Writes](#sparse--large-world-writes-eviction-normalized)
4. Chunk-map lookup benchmark (internal engine path):
   `chunkdb_chunk_map_bench` — times point reads and writes across many
   loaded chunks and inside one chunk, and the two chunk-map lookups alone,
   see [Positions instead of keys](../design/COLUMNS_DESIGN.md#positions-instead-of-keys)

## Benchmark Quick Start

Binaries:
- `./build/chunkdb_server_bench` (protocol benchmark, primary)
- `./build/chunkdb_bench` (direct storage benchmark, internal)

Discover flags:

```bash
./build/chunkdb_server_bench --help
./build/chunkdb_bench --help
```

First command to run (protocol path):

```bash
./build/chunkdb_server_bench --server-mode spawn --tests ping,set,get --requests 5000
```

## Common Benchmark Commands

For an existing server, log in with a user authorized for an explicitly created `default` table containing one `bits(N)` column.
The examples use `admin` and its password file; replace them with your credentials.

```bash
# protocol benchmark against a pre-started server (primary path)
./build/chunkdb_server_bench \
  --uri chunk://admin@127.0.0.1:4242/ --password-file ./admin.password \
  --tests ping,set,get,chunkgetstate,mixed \
  --requests 5000 --clients 50 --pipeline 1 --keyspace 512 --seed 1337

# sparse low-cache write pressure
./build/chunkdb_server_bench \
  --uri chunk://admin@127.0.0.1:4242/ --password-file ./admin.password \
  --tests set \
  --requests 20000 --clients 50 --pipeline 1 --keyspace 200000

# spawn mode (benchmark starts/stops server)
./build/chunkdb_server_bench \
  --server-mode spawn \
  --host 127.0.0.1 --port 4242 \
  --tests ping,set,get,chunkgetstate,mixed \
  --requests 5000 --clients 50 --pipeline 1 --keyspace 512 --seed 1337

# internal direct storage benchmark
./build/chunkdb_bench --ops 20000
```

## Sparse Low-Cache Protocol Snapshot (2026-03-19)

This snapshot predates the eviction changes of September 2026 and the 2.0 storage format.
Sparse low-cache 5x protocol benchmark snapshot (`relaxed` mode):
- macOS (Apple M1 Pro, 32 GB):
  - [server-sparse-low-cache-set-20260319-macos-5x-summary.txt](../../bench/artifacts/manual-runs/server-sparse-low-cache-set-20260319-macos-5x-summary.txt)
  - [server-sparse-low-cache-set-20260319-macos-5x.csv](../../bench/artifacts/manual-runs/server-sparse-low-cache-set-20260319-macos-5x.csv)
- Windows CI (`windows-latest`, MSYS2 MinGW64):
  - [server-sparse-low-cache-set-20260319-windows-ci-23285270445-5x-summary.txt](../../bench/artifacts/manual-runs/server-sparse-low-cache-set-20260319-windows-ci-23285270445-5x-summary.txt)
  - [server-sparse-low-cache-set-20260319-windows-ci-23285270445-5x.csv](../../bench/artifacts/manual-runs/server-sparse-low-cache-set-20260319-windows-ci-23285270445-5x.csv)
  - [server-sparse-low-cache-set-20260319-windows-ci-23285270445-metadata.txt](../../bench/artifacts/manual-runs/server-sparse-low-cache-set-20260319-windows-ci-23285270445-metadata.txt)

## Protocol Benchmark (`chunkdb_server_bench`) (Primary)

Scenarios:
- `ping`
- `set`
- `get`
- `chunkgetstate` (`GET CHUNK`: a chunk form or `NULL` for an unwritten chunk)
- `mixed` (70/30 read/write)
- `world`, `canvas`, `simulation` (grid-world workloads, see [Hot-Path Budgets](../../CONTRIBUTING.md#hot-path-budgets))

Spawn mode takes `--durability-mode` and `--server-workers` for the server it starts. Workers execute statements, and multiple clients can share a smaller worker pool. Keep the worker count fixed when comparing runs.

Primary mode is `external` (connect to an already running server).  
Use `spawn` only when you explicitly want the benchmark to start/stop its own server.

```bash
# external mode (default): benchmark a pre-started server
printf 'change-me\n' > ./admin.password
./build/chunkdb_server --listen-uri chunk://127.0.0.1:4242/ --admin-user admin --admin-password-file ./admin.password --data-dir ./data --durability relaxed --workers 4
```

After the server is ready, create the benchmark table and run the workload from a second terminal:

```bash
chunk-cli --uri chunk://admin@127.0.0.1:4242/ --password-file ./admin.password \
  "CREATE TABLE IF NOT EXISTS default (bits bits(16)) CHUNK 16 x 16"
./build/chunkdb_server_bench \
  --uri chunk://admin@127.0.0.1:4242/ --password-file ./admin.password \
  --clients 50 --pipeline 1 \
  --requests 5000 \
  --tests ping,set,get,chunkgetstate,mixed \
  --keyspace 512 --seed 1337
```

```bash
# spawn mode (opt-in): benchmark binary starts/stops its own server
./build/chunkdb_server_bench \
  --server-mode spawn \
  --host 127.0.0.1 --port 4242 \
  --clients 50 --pipeline 1 \
  --requests 5000 \
  --tests ping,set,get,chunkgetstate,mixed \
  --keyspace 512 --seed 1337
```

```bash
# JSON output for artifacts/CI
./build/chunkdb_server_bench \
  --uri chunk://admin@127.0.0.1:4242/ --password-file ./admin.password \
  --requests 5000 \
  --output json > bench-server.json
```

URI note:
- `--uri chunk://user[:password]@host:port/` logs in as that user; a password in the URI shows up in shell history and process listings, so prefer `--password-file`. Spawn mode with `--user` creates that user as the spawned server's first administrator; without a user the spawned server runs with `--auth none`.
- explicit flags (`--host`, `--port`, `--user`) override URI values when both are provided.
- `chunks://` is currently rejected by `chunkdb_server_bench` until TLS benchmark transport is implemented.

Comparability constraints:
- keep the same server config (durability mode, geometry, worker count)
- keep the same `--seed`
- keep the same `--tests`, `--clients`, `--pipeline`, and `--requests`
- do not compare runs where one uses `external` and the other uses `spawn` unless that is the explicit variable

`chunkgetstate` counts each real `GET CHUNK` reply, including `NULL`, as one
completed read. It keeps the recorded workload's random chunk coordinates
(`0..keyspace-1` on each axis), request count and seed without adding a prefill
that would change cache warmth or the working set. Written forms still have
their full length validated. Historical runs returned an empty chunk form for
unwritten chunks; their request workload is unchanged, but response bytes and
serialization cost differ from the current `NULL` reply. Compare server
revisions with the same benchmark harness and record the protocol behavior;
historical absolute timings are not an unchanged serialization baseline.
The reported `payload_bytes` is the nominal written-form size, not a measured
byte count or an average that includes `NULL` replies.
Grid workloads prefill their region and continue to require chunk forms.

`--ops` is kept as an alias for `--requests` for backward compatibility.

## Storage Benchmark (`chunkdb_bench`) (Internal)

Scenarios:
- point writes
- point reads
- hot chunk writes
- chunk reads (text)
- chunk reads (binary)
- mixed read/write (70/30)
- sparse world writes
- dense world writes
- cold start reads
- warm cache reads
- typed point writes, typed point reads and typed hot chunk writes: the same patterns on a table with four columns (`id u10 REQUIRED, light u4 DEFAULT 15, temp i8 NULL, solid bool`), written and read with `SetBlock` and `GetBlock`

Run:

```bash
./build/chunkdb_bench --ops 20000
```

### Storage layout against the previous format (2026-10-06, macOS/APFS)

Same host and session, Release builds of `5fcd153` (before the storage
format) and `13c91c2`, 15 alternating repetitions of
`chunkdb_bench --ops 20000`; medians in ops/s:

| Scenario | Before | Current format | Change |
| --- | ---: | ---: | ---: |
| `point_writes` | 72576 | 70016 | -3.5% |
| `hot_chunk_writes` | 5898327 | 5906238 | +0.1% |
| `dense_world_writes` | 153506 | 150296 | -2.1% |
| `sparse_world_writes` | 13820 | 13826 | +0.0% |
| `mixed_rw_70_30` | 402892 | 399043 | -1.0% |
| `cold_start_reads` | 42700 | 41465 | -2.9% |

`chunkdb_large_world_bench --scenario sparse-writes` (relaxed, 10 repeats
each): 6447 vs 6438 ops/s, 0.1515 ms per eviction in both. On disk, a chunk
image at the default geometry grows by 44 bytes (608 to 652) and a WAL by 24
bytes per file plus 12 bytes per one-block mutation; allocated space is
unchanged (+0.3% for the benchmark's 21023 WAL files). One host, one
filesystem; Linux and Windows were not measured for this comparison. Raw data
and commands:
[summary](../../bench/artifacts/manual-runs/format-2.0-20261006-macos-summary.txt),
[metadata](../../bench/artifacts/manual-runs/format-2.0-20261006-macos-metadata.txt).

### Typed columns (2026-10-08, macOS/APFS)

Budget: tables with one `bits(N)` column keep their bytes and stay within the hot-path budgets; the typed scenarios of `chunkdb_bench` are a new baseline. Release builds of main `7356e56` and the typed-columns change (#61 step 2), Apple M1 Pro.

`scripts/bench/compare_budgets.py`, 15 alternating runs, relaxed profile, median req/s change against main (runs 2 and 3 compare the same two binaries):

| Scenario | Run 1 | Run 2 | Run 3 |
| --- | ---: | ---: | ---: |
| `world` | -1.5% | -5.2% | +0.5% |
| `canvas` | -3.9% | +0.7% | +0.8% |
| `simulation` | -2.8% | +2.2% | +1.1% |

Run 1 was taken before the canonicalization of whole-chunk writes learned to skip fully present groups of blocks; its fsync-wal profile (report only) was within ±2%. `chunkdb_bench --ops 20000`, 15 alternating runs, medians in ops/s: the bit-string scenarios within -1.4% to +4.3%; on the four-column table `typed_point_writes` 83696, `typed_point_reads` 6750485, `typed_hot_chunk_writes` 4603433. Raw data and commands: [summary](../../bench/artifacts/manual-runs/typed-columns-20261008-macos-summary.txt), [metadata](../../bench/artifacts/manual-runs/typed-columns-20261008-macos-metadata.txt).

## Sparse / Large-World Writes (eviction-normalized)

`chunkdb_bench`'s `sparse_world_writes` scenario reports a *mixed* average:
it touches ~20000 distinct chunks against `max_loaded_chunks=16384`, so roughly
a quarter of its operations pay the eviction path and the rest are ordinary
in-cache writes. Its ops/s therefore moves with the cache-size / fresh-chunk
ratio, which is exactly why three different "sparse throughput" numbers
(~355, 256->626 and 58-115 ops/s) were quoted across this file,
[KNOWN_LIMITATIONS.md](../KNOWN_LIMITATIONS.md) and the issue tracker for the same
underlying behavior.

`chunkdb_large_world_bench` removes that degree of freedom. It pre-fills the
cache with exactly `max_loaded_chunks` fresh chunks **outside** the measured
window. The measured writes trigger batched evictions, and the benchmark
reports the eviction counters next to the throughput:

```bash
cmake -S . -B build-bench -DCMAKE_BUILD_TYPE=Release
cmake --build build-bench --target chunkdb_large_world_bench

# steady-state single writer
./build-bench/chunkdb_large_world_bench --cache 16384 --chunks 5000 --threads 1 \
    --repeats 5 --durability relaxed --data-dir "$TMPDIR/chunkdb-lw"

# writer scaling
for t in 1 4 8 16 32 64; do
  ./build-bench/chunkdb_large_world_bench --cache 16384 --chunks 15000 --threads $t \
      --repeats 5 --durability relaxed --output csv --data-dir "$TMPDIR/chunkdb-lw"
done
```

Read **`ms_per_eviction`** alongside `ops_s` and the actual eviction count.
The former normalizes the full write window by successful removals. The profile is
pinned inside the binary (default geometry, `relaxed`,
`wal_group_commit_updates=8`, `checkpoint_update_interval=256`,
`checkpoint_wal_bytes=1 MiB`, `background_maintenance=off`). The archived
workloads vary `--cache`, `--chunks`, `--threads` and `--durability`.

Two further methodology points, both deliberate:
- RSS is the process's **current** resident size, not `getrusage(ru_maxrss)`.
- Store teardown is excluded by default (`--close-store` includes it): closing
  flushes every resident dirty chunk, i.e. `O(max_loaded_chunks)` more of the
  same brackets the measured window already prices.

### Recorded for the 2.0 engine (2026-10-06, macOS/APFS)

The latest large-world record is the run at `13c91c2`, the commit that completed the 2.0 storage format.
Host: Apple M1 Pro, 32 GB RAM, macOS 27.0, APFS on the internal SSD, `F_FULLFSYNC` honored; Apple clang 21.0.0, Release.
`--scenario sparse-writes --cache 16384 --threads 1 --durability relaxed`, 10 repeats: median 6438 ops/s, 0.1515 ms per eviction, 1.025 evictions per write.
Artifacts: [summary](../../bench/artifacts/manual-runs/format-2.0-20261006-macos-summary.txt), [rows](../../bench/artifacts/manual-runs/format-2.0-20261006-macos-large-world-sparse.csv), [metadata](../../bench/artifacts/manual-runs/format-2.0-20261006-macos-metadata.txt).
Later engine changes are not reflected, among them the bounded FLUSH WAL and shutdown time (`aa44899`) and eviction outside the large-chunk lock (`02387dd`).

Not recorded on this host for the 2.0 engine: writer scaling, durability modes other than `relaxed`, open time on a large world and the CHUNKSCAN page cost; the [Linux record](#recorded-for-the-20-engine-2026-11-08-linuxext4) has them.
The macOS writer-scaling table below and the [CHUNKSCAN record](../../bench/artifacts/manual-runs/chunkscan-warm-vs-cold-20260907-macos-summary.txt) describe earlier engines.

#### Resident memory per chunk

In the same run, current RSS growth over the warm-up divided by the 16384 chunks it loaded (`rss_bytes_per_warm_chunk`) was 1332 and 1338 B on the first repeat of each `13c91c2` process and 1196 to 1261 B on later repeats.
That is the default geometry (16x16 blocks of 16 bits, 544 B of chunk state), so a full 16384-chunk cache took about 21 MiB.
The figure includes heap freed but not returned to the operating system; use it for capacity planning, not as the size of the chunk structures.
To measure it on another host, read `rss_bytes_per_warm_chunk` of the first repeat:

```bash
./build-bench/chunkdb_large_world_bench --scenario sparse-writes --cache 16384 --repeats 5 \
    --durability relaxed --output csv --data-dir "$TMPDIR/chunkdb-lw"
```

For another geometry or with variable values, measure the server as described in [Server flags](../SERVER_FLAGS.md#directory-and-shared-resources).

### Recorded for the 2.0 engine (2026-11-08, Linux/ext4)

Run at main `0645b43` with `chunkdb_large_world_bench`, the default geometry and `--cache 16384` unless stated.
Host: AMD Ryzen 5 4600H (6 cores, 12 threads), 14.49 GiB RAM, Linux 7.0, ext4 on a SATA SSD, durable sync `fdatasync` (median 1.1–1.2 ms); GCC 15.2.0, Release.
Artifacts: [rows](../../bench/artifacts/manual-runs/large-world-20261108-linux-rows.txt), [metadata and commands](../../bench/artifacts/manual-runs/large-world-20261108-linux-metadata.txt).

Single writer, `--chunks 5000`, 5 repeats (medians):

| Durability | ops/s | ms per eviction | RSS per warm chunk, first repeat |
| --- | --- | --- | --- |
| `relaxed` | 17358 | 0.056 | 1380 B |
| `fsync-wal` | 650 | 1.501 | 2390 B |

For #325, later repeats in the same process added about 922–969 B per warm chunk in `relaxed` and 1420–1461 B in `fsync-wal`. The benchmark samples current RSS before opening the store and after the warm-up writes. The recorded build kept earlier stores alive by default. For the allocation paths and commands to collect live heap profiles, see [Resident chunk memory in sparse writes](../design/RESIDENT_CHUNK_MEMORY.md).

Writer scaling, `relaxed`, `--chunks 15000`, 5 repeats (median, range):

| Writers | ops/s |
| --- | --- |
| 1 | 17019 (16803–17170) |
| 4 | 18881 (6117–31379) |
| 8 | 39779 (7428–40889) |
| 16 | 50269 (44686–50865) |
| 32 | 38609 (38005–41152) |
| 64 | 31753 (24750–33125) |

Throughput peaks at 16 writers on this 12-thread host. The lowest four-writer repeat reached about a third of its median. The lowest eight-writer repeat fell further below its median.

For #326, all four-writer repeats recorded 16,424 evictions and WAL batch flushes. The eight-writer repeats recorded 16,456 or 16,457 of each. Neither group recorded checkpoints. The two slow eight-writer repeats also had slower single-writer warm-ups at 1.56 and 2.02 s against 0.18–0.19 s in the other repeats. The durable-sync probe for that invocation was 278 ms, against 1.1 ms for four and sixteen writers. The probe ran once per invocation. The rows establish that the slow runs performed similar amounts of eviction and flush work, and leave per-run CPU, off-CPU and I/O wait unmeasured.

See the [writer scaling investigation](#writer-scaling-investigation-326) for the code-path audit and repeat commands.

FLUSH WAL of 65536 dirty chunks (`--scenario flush --cache 65536 --threads 8`, 3 repeats): 11.6, 14.3 and 14.3 s; closing the store afterwards took 6.6–7.1 s.

Cold loads after eviction (`--scenario evict-load --chunks 50000`, 3 repeats): p50 113 and 113 µs, p99 312 and 318 µs in two repeats; the third, slower throughout, gave p50 476 µs and p99 1018 µs.

CHUNKSCAN over the whole world (`--scenario chunkscan --cache 65536 --threads 8 --scan-limit 1024`, 1024 coordinates per page):

| World chunks | Pages | Cold scan | Warm scan | Large-chunk directories listed |
| --- | --- | --- | --- | --- |
| 20000 | 20 | 0.39–0.41 s | 0.048–0.050 s | 437 |
| 200000 | 196 | 5.58–5.96 s | 2.93–3.03 s | 7525 |
| 1000000 (1 repeat) | 977 | 269.3 s | 223.4 s | 120566 |

The cold cost per page grows with the world: about 20 ms at 20000 chunks, 30 ms at 200000 and 276 ms at 1000000, while the 15625 large-chunk directories of the 1000000-chunk world were listed 120566 times in one scan.

Opening a table (the `startup recovery summary` log line on reopen): 37–38 ms for 20000 WAL files; with 200000 and 1000000 chunks the startup scan stopped at its 100000-file cap (`scan_capped=true`) after 158–162 ms and 324 ms.

Not recorded for the 2.0 engine: Windows.

### Writer scaling investigation (#326)

The archived table is the before record. The benchmark fills the cache with single-threaded writes, then claims one fresh coordinate per measured write using a shared atomic index. Each coordinate is written once, with one changed 16-bit value and one newly present block. Writers that claim nearby coordinates can share an 8 × 8 large-chunk container. Store open, warm-up and cleanup are outside `total_s`. The measured window includes writer launch and join. The historical driver released the stores without closing by default. The current driver closes each store before cleanup, so the heap and filesystem state inherited by later repeats can differ. [Benchmark](../../bench/large_world_bench.cpp#L653)

| Work | Cost in this workload |
| --- | --- |
| Fresh coordinate | One cache miss with a global map lookup and a large-chunk lock. The miss allocates empty payload and presence buffers (512 and 32 bytes), a regular chunk and its shared-pointer control block, and map entries. It records a candidate under the eviction-state mutex. The directory probe can enumerate existing siblings while the loader holds the large-chunk lock. On `0645b43` the loader also checks the absent image and WAL paths even when the directory is absent. No image or WAL is read on these fresh coordinates. [Cache insertion](../../src/chunk_cache.cpp#L229), [file probes](../../src/chunk_cache.cpp#L629), [directory enumeration](../../src/atomic_write.cpp#L133) |
| First mutation | Under the new chunk's exclusive lock, grow rollback scratch and the staged WAL vector for this chunk. The thread-local after-image scratch grows once per writer for this fixed width. Reserve a revision, prepare and publish the coordinate index entry and population membership, read wall time, update the shared commit time, and encode a checksummed frame with two spans (value and presence). No transaction history copy is needed. One staged mutation is below the eight-update WAL batch trigger and both checkpoint thresholds. [Mutation](../../src/block_ops.cpp#L289), [commit](../../src/block_ops.cpp#L184), [coordinate index](../../src/chunk_coordinate_index.cpp#L527), [checkpoint eligibility](../../src/checkpoint.cpp#L62) |
| Inline eviction | An insertion over the count limit can make its writer evict before staging its own frame. The count target is 15,360, so a lone writer's first pass can remove 1,025 victims. Concurrent passes use independent starting counts and account removals in bulk at the end. Each pass reads a steady clock and holds the shared store-registry lock while filling a victim vector and collecting affected containers. Every probed candidate takes queue locks and can take global and container locks. A successful removal also locks the victim for its WAL and takes container and victim locks again for the erase. Post-pass container checks, candidate refill and retirement can do additional shared work. [Watermark and pass](../../src/eviction.cpp#L436), [victim](../../src/eviction.cpp#L233), [post-pass](../../src/eviction.cpp#L390) |
| First WAL flush of a victim | One staged frame forces a rollback-boundary path probe, a parent-directory cache lookup and possible directory creation, a temporary append stream open/create, header and frame writes through that stream, and close. Relaxed eviction tracks the unsynced file and directory under a shared mutex. The snapshot-generation bracket updates shared mapped state. Neither the relaxed append nor the mapped bracket syncs the WAL or directory. The filesystem can still block these operations on metadata, dirty-page writeback or its journal. [WAL batch](../../src/wal_writer.cpp#L524), [stream and parent cache](../../src/wal_stream_pool.cpp#L295), [unsynced tracking](../../src/barrier.cpp#L360), [generation bracket](../../src/snapshot_generation.cpp#L933) |

**Ranked causes and how to distinguish them**

1. **Host I/O or scheduling stalls.** The eight-writer warm-up slowed in the same repeats as the measured writes. Warm-up is single-threaded and stops at the cache limit, so competing eviction passes cannot explain that warm-up. The invocation-wide sync probe also slowed, but it sampled a separate file before all repeats. The four-writer evidence is weaker. Some warm-ups slowed and the slowest warm-up and slowest write window occurred in different repeats. On ext4, compare slow and fast rows at the same writer count using `writer_runqueue_s`, `writer_off_cpu_s`, `writer_blkio_s`, `machine_cpu_iowait_s`, I/O pressure and the backing device's write/flush times. Rising runnable delay with low I/O delay points to CPU scheduling. Longer metadata or append calls with elevated I/O pressure, followed by the tail shrinking on tmpfs, implicate filesystem or device waits. Compare otherwise idle ext4 repeats too. A tmpfs repeat alone changes version-clock sync and filesystem metadata costs together.
2. **One synchronous version-clock extension in every historical measured window.** In `0645b43:src/version_clock.cpp:26–29,193–223,286–340`, the first warm-up mutation extends the fresh clock by 16,384 tokens. The 16,384 warm-up writes consume that range. The first measured revision reservation then takes the version-clock mutex and performs one atomic ceiling replacement with a file sync and a directory sync. Writers reaching it before publication can wait behind it. This is a proven stall opportunity, including in relaxed mode, and the archive has no per-repeat timing for it. Main already incorporates the fix from `1c722bee`. The first reservation still pays in warm-up, but 31,384 total writes fall below the 32,768-token prefetch point of the initial 65,536-token range. For this profile the expected measured effect is one fewer ceiling replacement, one fewer file sync and one fewer directory sync per repeat, with zero version-clock wait in the measured window. Compare the clock-file sync and mutex-wait durations in the trace below with the slow repeat's excess wall time. Short clock syncs and waits would refute it as the principal cause of an outlier. [Range and reservation](../../src/version_clock.cpp#L43), [ceiling write](../../src/version_clock.cpp#L370), [wait and prefetch](../../src/version_clock.cpp#L565), [concurrency regression coverage](../../tests/version_clock_tests.cpp#L129)
3. **Eviction and shared-lock contention.** Equal successful eviction counts allow different numbers of unsuccessful probes, different wait times and different time per flush. Compare `eviction_probes`, `eviction_snapshot_builds`, `eviction_recency_skips` and `eviction_no_progress_cycles` per successful eviction, along with writer CPU and off-CPU totals. Inspect long worker futex waits with call stacks to distinguish eviction/cache/index/WAL bookkeeping from the version clock and thread joins. A tail with extra probes and CPU, or engine-lock waits that persist on tmpfs, would support this cause. Similar probe totals and no significant engine-lock waits in a reproduced slow repeat would weaken it. The archived 32- and 64-writer rows clearly do more eviction work and leave fewer resident chunks. The four- and eight-writer outliers had essentially the same removal counts as their faster repeats.

Checkpoint bursts are ruled out for these rows. They recorded zero checkpoints, and the workload writes each coordinate just once. `ms_per_eviction` divides the entire write window by successful removals, so it includes work and waits from both the mutation and eviction paths.

**Linux repeat commands**

Set `ext4_dir` and `tmpfs_dir` to existing benchmark parents on the intended mounts. Record the revision, build flags, CPU governor and affinity, open-file limit, mounts, background load and kernel settings. Check `kernel.sched_schedstats` and `kernel.task_delayacct` before sampling, and retain the raw CSV and stderr for each invocation. Run the ext4 matrix with and without the diagnostics, and match slow and fast repeats by `run` within each invocation.

```bash
bench=./build-bench/chunkdb_large_world_bench
for writers in 1 4 8 16 32 64; do
  "$bench" --scenario sparse-writes --cache 16384 --chunks 15000 --threads "$writers" \
    --repeats 5 --durability relaxed --output csv --data-dir "$ext4_dir" \
    >"ext4-$writers.csv"
  "$bench" --scenario sparse-writes --cache 16384 --chunks 15000 --threads "$writers" \
    --repeats 5 --durability relaxed --output csv --data-dir "$ext4_dir" --system-stats \
    >"ext4-$writers-system.csv" 2>"ext4-$writers-system.log"
done
for writers in 4 8; do
  "$bench" --scenario sparse-writes --cache 16384 --chunks 15000 --threads "$writers" \
    --repeats 5 --durability relaxed --output csv --data-dir "$tmpfs_dir" --system-stats \
    >"tmpfs-$writers.csv" 2>"tmpfs-$writers-system.log"
done
```

Use Release binaries for `0645b43` and the current revision in `build-baseline` and `build-current`. The baseline deletes its entire `--data-dir` tree on success. Give each invocation a fresh disposable child and write the trace and CSV to the working directory. This trace is for syscall attribution because tracing changes scheduling and syscall timing. In each run directory, identify the baseline clock replacement after WAL creation starts and before the first measured writer can publish its revision. Check the durations of the clock temporary file's sync and its containing directory's sync. Compare long `mkdir`, file open, append and directory enumeration calls with the writer and device wait data. If futex waits dominate, repeat the same commands with `-k -e trace=futex` in place of the syscall filter and inspect the blocked user stacks.

```bash
: "${ext4_dir:?set ext4_dir to the ext4 benchmark parent}"
for revision in baseline current; do
  for writers in 4 8; do
    data=$(mktemp -d -- "$ext4_dir/large-world-$revision-$writers.XXXXXXXX") || exit 1
    strace -f -ttt -T -yy -e trace=%file,getdents64,write,close,fsync,fdatasync,futex \
      -o "$revision-$writers.strace" \
      "./build-$revision/chunkdb_large_world_bench" --scenario sparse-writes \
      --cache 16384 --chunks 15000 --threads "$writers" --repeats 5 \
      --durability relaxed --output csv --data-dir "$data" >"$revision-$writers-trace.csv" || exit 1
    if [ -d "$data" ]; then
      rmdir -- "$data" || exit 1
    fi
  done
done
```

To isolate the version-clock change, build the Release target at `aed68d17` (the parent of `1c722bee`) in `build-clock-before` and at `1c722bee` in `build-clock-after`. These revisions contain the same large-world driver. Use `--close-store` on both sides so they both flush and close after each measured repeat. Run on the same machine and mount with identical build settings. Compare `total_s`, the scaling and tail in `ops_s`, the eviction and WAL counters, and `close_s` at each writer count. Keep this pair separate from the archived trace, which used the historical default close mode.

```bash
: "${ext4_dir:?set ext4_dir to the ext4 benchmark parent}"
for writers in 4 8; do
  for revision in clock-before clock-after; do
    data=$(mktemp -d -- "$ext4_dir/large-world-$revision-$writers.XXXXXXXX") || exit 1
    "./build-$revision/chunkdb_large_world_bench" --scenario sparse-writes \
      --cache 16384 --chunks 15000 --threads "$writers" --repeats 5 \
      --durability relaxed --close-store --output csv --data-dir "$data" \
      >"$revision-$writers.csv" || exit 1
  done
done
```

The after table and attribution of the remaining outliers await the matched Linux repeats.


### Measured Snapshot (2026-09-05, macOS/APFS, before 2.0)

> This snapshot predates the eviction-bracket coalescing (`e19b062`), the lazily created per-chunk WAL stream (`aa265ac`) and the 2.0 storage format.
> Its per-eviction cost, memory per chunk and writer-scaling table describe the engine at `3c14ec3`; for the 2.0 engine see [Recorded for the 2.0 engine](#recorded-for-the-20-engine-2026-10-06-macosapfs).

Host: Apple M1 Pro (arm64), 32 GB RAM, macOS 26.6.2, APFS on the internal SSD.
`F_FULLFSYNC` confirmed honored by that filesystem (the benchmark probes it and
reports whether `src/durability_io.cpp`'s fallback to plain `fsync` was taken).
`max_loaded_chunks=16384`, `relaxed`, 5 repeats per row.

Steady-state single writer (`--chunks 5000 --threads 1`):

| Metric | Value |
| --- | ---: |
| new-chunk `ops_s` | 83.6 (stddev 7.9) |
| **`ms_per_eviction`** | **11.75 (stddev 1.16)** |
| `evictions` per 5000 measured writes | 5125 (1.025 per write) |
| `eviction_forced_wal_flushes` / `wal_batch_flushes` | equal to `evictions` |
| `checkpoints` | 0 |
| median `F_FULLFSYNC` on the same filesystem | 3.93 ms |
| current RSS per resident chunk (544 B of state) | ~5975 B (~93 MiB for 16384) |

One eviction costs 2.99 measured `F_FULLFSYNC`s. That matches the code exactly:
the snapshot-generation bracket around each forced WAL flush performs three
durable syncs of a 16-byte record — `F_FULLFSYNC` of the odd record plus an
`fsync` of its directory, then `F_FULLFSYNC` of the even record — while the
chunk's own ~600 B are deliberately not synced in `relaxed`.

Writer scaling (`--chunks 15000`, same cache):

| Writers | `ops_s` | `ms_per_eviction` | evictions per write | resident chunks at end |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 86.2 ± 5.9 | 11.364 ± 0.807 | 1.02 | 16009 |
| 4 | 135.5 ± 6.7 | 6.010 ± 0.306 | 1.23 | 12928 |
| 8 | 396.2 ± 12.7 | 1.695 ± 0.076 | 1.49 | 9011 |
| 16 | 1272.5 ± 699.4 | 0.632 ± 0.369 | 1.69 | 6043 |
| 32 | 3502.6 ± 864.8 | 0.149 ± 0.058 | 2.07 | 300 |
| 64 | 2789.2 ± 138.6 | 0.172 ± 0.009 | 2.09 | 2 |

Concurrent writers share one bracket, which is where the ~68x drop in
per-eviction cost between 1 and 32 writers comes from; the knee is at 32.
Read the `ops_s` column with care: the eviction pass also overshoots more as
writers are added (evictions per write 1.02 -> 2.09) and the cache ends nearly
empty at 32-64 writers, so part of that column is a shrinking resident set
rather than bracket sharing. The 16-writer row is bimodal on this host, hence
its spread.

Memory: the ~5975 B per resident chunk is the *current* resident size with the
cache exactly full, measured on the first repeat of each benchmark process.
Measuring current rather than peak RSS did **not** lower the figure, so the
previously reported ~5.6 KiB per resident chunk is confirmed rather than being a
`ru_maxrss` artifact. It does include heap freed but not returned to the OS, so
use it for capacity planning, not as the size of the per-chunk structures.

Cross-check on the same host and session, `chunkdb_bench --ops 20000`:
`sparse_world_writes ops_s=358.69` with `evictions=5125`
(`evictions_per_op=0.2562`), i.e. `55.76 s / 5125 = 10.9 ms` per eviction — the
same physical cost as the steady-state 11.75 ms. The historical "~355 sparse
ops/s" figure therefore reproduces exactly and was never in conflict with the
"58-115 ops/s" steady-state figure; the two simply evict on 26% and 100% of
their operations respectively.

Artifacts:
- [large-world-sparse-set-20260905-macos-metadata.txt](../../bench/artifacts/manual-runs/large-world-sparse-set-20260905-macos-metadata.txt)
- [large-world-sparse-set-20260905-macos-5x-summary.txt](../../bench/artifacts/manual-runs/large-world-sparse-set-20260905-macos-5x-summary.txt)
- [large-world-sparse-set-20260905-macos-5x.csv](../../bench/artifacts/manual-runs/large-world-sparse-set-20260905-macos-5x.csv)
- [large-world-sparse-set-20260905-macos-threads-5x.csv](../../bench/artifacts/manual-runs/large-world-sparse-set-20260905-macos-threads-5x.csv)
- [large-world-sparse-set-20260905-macos-chunkdb-bench-crosscheck.txt](../../bench/artifacts/manual-runs/large-world-sparse-set-20260905-macos-chunkdb-bench-crosscheck.txt)

Not measured yet: Linux/ext4 (where the durable sync is `fdatasync`, not
`F_FULLFSYNC`), Windows, and durability modes other than `relaxed`. A second
host is needed before any of these numbers can be presented as
platform-independent.

## Historical snapshots (legacy command syntax)

The sections below preserve earlier measured snapshots and historical commands exactly as recorded.

### Measured Snapshot (Apple M1 Pro, 32 GB RAM)

These are real measured runs executed locally on:
- CPU: Apple M1 Pro
- RAM: 32 GB
- Date: 2026-03-13

Commands used:

```bash
# historical command syntax (legacy snapshot)
./build/chunkdb_bench --ops 20000
./build/chunkdb_server_bench --ops 5000 --port 4242
```

Durability mode for both benchmark binaries in this snapshot: `relaxed`.

Benchmark config note:
- this snapshot uses `wal_group_commit_updates=8` inside benchmark store configs (relaxed-mode benchmark tuning).

Raw outputs (committed):
- baseline before optimization pass:
  - [bench/artifacts/manual-runs/direct-20260313-112616-before.txt](../../bench/artifacts/manual-runs/direct-20260313-112616-before.txt)
  - [bench/artifacts/manual-runs/server-20260313-112616-before.txt](../../bench/artifacts/manual-runs/server-20260313-112616-before.txt)
- after optimization pass:
  - [bench/artifacts/manual-runs/direct-20260313-112616-after.txt](../../bench/artifacts/manual-runs/direct-20260313-112616-after.txt)
  - [bench/artifacts/manual-runs/server-20260313-112616-after.txt](../../bench/artifacts/manual-runs/server-20260313-112616-after.txt)

### Direct Storage Path Results (After Optimization Pass)

| Scenario | Ops | Ops/s | p50 (us) | p95 (us) | p99 (us) | Durability | Cache state |
| --- | ---: | ---: | ---: | ---: | ---: | --- | --- |
| `point_writes` | 20000 | 198921.76 | 0.25 | 25.29 | 101.33 | `relaxed` | warm |
| `point_reads` | 20000 | 7670917.63 | 0.08 | 0.12 | 0.21 | `relaxed` | warm |
| `mixed_rw_70_30` | 20000 | 626261.49 | 0.12 | 0.38 | 56.67 | `relaxed` | warm |
| `chunk_reads_text` | 5000 | 108571.35 | 8.96 | 9.62 | 12.25 | `relaxed` | warm |
| `chunk_reads_binary` | 5000 | 10320812.12 | 0.08 | 0.08 | 0.08 | `relaxed` | warm |
| `cold_start_reads` | 5000 | 18387.81 | 0.21 | 284.29 | 341.58 | `relaxed` | cold-start |
| `warm_cache_reads` | 5000 | 8504601.84 | 0.08 | 0.17 | 0.21 | `relaxed` | warm-cache |

### Server-Path Results (After Optimization Pass)

| Scenario | Ops | Ops/s | p50 (us) | p95 (us) | p99 (us) | Durability | Cache state |
| --- | ---: | ---: | ---: | ---: | ---: | --- | --- |
| `protocol_set` (point write) | 5000 | 46102.25 | 17.04 | 42.42 | 111.46 | `relaxed` | warm |
| `protocol_get` (point read) | 5000 | 59744.27 | 17.08 | 23.92 | 42.46 | `relaxed` | warm |
| `protocol_mixed_70_30` | 5000 | 61482.47 | 11.04 | 22.21 | 116.58 | `relaxed` | warm |
| `protocol_chunk` | 1250 | 32995.46 | 28.71 | 43.58 | 65.50 | `relaxed` | warm |
| `protocol_chunkbin` | 1250 | 52684.08 | 18.08 | 27.25 | 42.38 | `relaxed` | warm |
| `protocol_ping` | 5000 | 45233.38 | 17.17 | 61.29 | 83.88 | `relaxed` | warm |
| `protocol_info` | 5000 | 51682.32 | 17.96 | 29.92 | 50.00 | `relaxed` | warm |

### Windows Native Snapshot (2026-03-15, Local Machine)

These results were imported from a real Windows-native run on:
- OS: Windows 10 (10.0.26200.7922)
- CPU: AMD Ryzen 5 4600H
- RAM: 16 GB
- Durability mode: `relaxed`
- Lock mode: `serial-mutex` (MinGW default safety path at that time)

Raw logs:
- direct: [bench/artifacts/manual-runs/direct-20260315-windows-native.txt](../../bench/artifacts/manual-runs/direct-20260315-windows-native.txt)
- server: [bench/artifacts/manual-runs/server-20260315-windows-native.txt](../../bench/artifacts/manual-runs/server-20260315-windows-native.txt)
- smoke tests: [bench/artifacts/manual-runs/smoke-20260315-windows-native.txt](../../bench/artifacts/manual-runs/smoke-20260315-windows-native.txt)
- metadata/commands: [bench/artifacts/manual-runs/windows-native-20260315-metadata.txt](../../bench/artifacts/manual-runs/windows-native-20260315-metadata.txt)

Key direct-path throughput (`chunkdb_bench --ops 20000`):
- `point_writes`: 15709.57 ops/s
- `point_reads`: 551511.14 ops/s
- `mixed_rw_70_30`: 32314.51 ops/s
- `chunk_reads_binary`: 1038421.60 ops/s
- `sparse_world_writes`: 276.59 ops/s

Note on `sparse_world_writes` in this snapshot: it runs with
`max_loaded_chunks=16384` against ~20000 distinct chunks, so only part of the
operations pay the eviction path and the ops/s average moves with that ratio.
It is not comparable with an eviction-normalized figure; see
[Sparse / Large-World Writes](#sparse--large-world-writes-eviction-normalized).

Key server-path throughput (historical command syntax, legacy snapshot: `chunkdb_server_bench --ops 5000 --port 4242`):
- `protocol_ping`: 22080.71 ops/s
- `protocol_info`: 16878.04 ops/s
- `protocol_set`: 7894.57 ops/s
- `protocol_get`: 18543.66 ops/s
- `protocol_chunkbin`: 17855.61 ops/s

Important caveat in this local run:
- the server benchmark produced valid metrics for all measured scenarios, then failed during cleanup because `writer.lock` in the benchmark temp directory was still in use.

Stability hardening note for later runs:
- benchmark teardown was updated after this snapshot to fully destroy server/store objects before cleanup and to use bounded Windows sharing-violation retries for temp-dir removal.
- treat the 2026-03-15 numbers above as workload behavior data, and the cleanup failure as a benchmark harness cleanup issue that is now tracked and addressed separately.

### Logging Volume A/B (info vs warn, Server Path)

Date: 2026-03-15  
Machine: Apple M1 Pro, 32 GB RAM  
Durability: `relaxed`  
Benchmark command (historical command syntax, legacy snapshot): `chunkdb_server_bench --ops 5000 --port 4242`  
Runs: 3 per mode, averaged.

Raw logs:
- [bench/artifacts/manual-runs/server-loglevel-20260315-info-run1.txt](../../bench/artifacts/manual-runs/server-loglevel-20260315-info-run1.txt)
- [bench/artifacts/manual-runs/server-loglevel-20260315-info-run2.txt](../../bench/artifacts/manual-runs/server-loglevel-20260315-info-run2.txt)
- [bench/artifacts/manual-runs/server-loglevel-20260315-info-run3.txt](../../bench/artifacts/manual-runs/server-loglevel-20260315-info-run3.txt)
- [bench/artifacts/manual-runs/server-loglevel-20260315-warn-run1.txt](../../bench/artifacts/manual-runs/server-loglevel-20260315-warn-run1.txt)
- [bench/artifacts/manual-runs/server-loglevel-20260315-warn-run2.txt](../../bench/artifacts/manual-runs/server-loglevel-20260315-warn-run2.txt)
- [bench/artifacts/manual-runs/server-loglevel-20260315-warn-run3.txt](../../bench/artifacts/manual-runs/server-loglevel-20260315-warn-run3.txt)

| Scenario | `info` avg ops/s | `warn` avg ops/s | `warn` vs `info` |
| --- | ---: | ---: | ---: |
| `protocol_ping` | 49089.00 | 55371.70 | +12.80% |
| `protocol_info` | 44513.80 | 45897.00 | +3.11% |
| `protocol_set` | 36683.20 | 41104.10 | +12.05% |
| `protocol_get` | 45935.80 | 49036.70 | +6.75% |
| `protocol_chunk` | 23266.10 | 24626.30 | +5.85% |
| `protocol_chunkbin` | 32367.90 | 35576.20 | +9.91% |
| `protocol_mixed_70_30` | 46953.50 | 49689.30 | +5.83% |

Interpretation:
- Hot-path INFO noise was reduced (no per-chunk replay INFO and no per-checkpoint begin/end INFO).
- `warn` mode is now the recommended throughput-focused runtime mode.
- `info` remains the default for bring-up observability and still provides startup/shutdown lifecycle visibility.
- No unacceptable regression was observed in the recommended (`warn`) mode in this A/B run.

### Windows Native Snapshot (2026-03-15, Post-Fix CI Run)

These results are from the successful Windows CI run after benchmark teardown hardening:
- run: `https://github.com/chunkdb/chunkdb/actions/runs/23108584332`
- job: `https://github.com/chunkdb/chunkdb/actions/runs/23108584332/job/67122047583`
- commit: `70023dd11c112834cf55cbae6a9f7b5e3cb16e39`
- host: `windows-latest` (`MSYS2 MinGW64`)
- durability mode: `relaxed`
- lock mode: `serial-mutex`

Raw logs:
- direct: [bench/artifacts/manual-runs/direct-20260315-windows-ci-70023dd-serial-mutex.txt](../../bench/artifacts/manual-runs/direct-20260315-windows-ci-70023dd-serial-mutex.txt)
- server: [bench/artifacts/manual-runs/server-20260315-windows-ci-70023dd-serial-mutex.txt](../../bench/artifacts/manual-runs/server-20260315-windows-ci-70023dd-serial-mutex.txt)
- metadata: [bench/artifacts/manual-runs/windows-ci-20260315-70023dd-metadata.txt](../../bench/artifacts/manual-runs/windows-ci-20260315-70023dd-metadata.txt)

Key direct-path throughput (`chunkdb_bench --ops 20000`):
- `point_writes`: 71121.81 ops/s
- `point_reads`: 560503.56 ops/s
- `mixed_rw_70_30`: 171466.74 ops/s
- `chunk_reads_binary`: 1101564.22 ops/s
- `sparse_world_writes`: 445.12 ops/s

Note on `sparse_world_writes` in this snapshot: it runs with
`max_loaded_chunks=16384` against ~20000 distinct chunks, so only part of the
operations pay the eviction path and the ops/s average moves with that ratio.
It is not comparable with an eviction-normalized figure; see
[Sparse / Large-World Writes](#sparse--large-world-writes-eviction-normalized).

Key server-path throughput (historical command syntax, legacy snapshot: `chunkdb_server_bench --ops 5000 --port 4242`):
- `protocol_ping`: 20605.39 ops/s
- `protocol_info`: 14363.00 ops/s
- `protocol_set`: 10699.16 ops/s
- `protocol_get`: 16374.17 ops/s

Cleanup status in this post-fix run:
- benchmark step succeeded and no temp-dir cleanup failure line was emitted.

Lock-mode experiment status:
- Windows shared-lock mode (`CHUNKDB_MINGW_SERIAL_CHUNK_LOCKS=OFF`) has not yet been validated in a stable CI benchmark run.

### Optimization Delta (Before -> After, Same Machine / Commands)

Selected scenarios from the paired run:

| Scenario | Before Ops/s | After Ops/s | Change |
| --- | ---: | ---: | ---: |
| direct `point_writes` | 37580.94 | 198921.76 | +429.3% |
| direct `hot_chunk_writes` | 2614720.88 | 6962779.76 | +166.3% |
| direct `mixed_rw_70_30` | 125310.34 | 626261.49 | +399.8% |
| server `protocol_set` | 11707.75 | 46102.25 | +293.8% |
| server `protocol_mixed_70_30` | 34059.47 | 61482.47 | +80.5% |
| server `protocol_chunkbin` | 46083.23 | 52684.08 | +14.3% |

Interpretation notes:
- largest gains are on write-heavy paths (`SET`, point writes, hot writes), consistent with WAL batching + write-path allocation reductions.
- `CHUNKBIN` remains materially more efficient than text chunk transfer.
- `PING` is within same order of magnitude but showed run-to-run variance in this pair.

### Sparse Write Investigation (Same Machine)

> **Scope note (added 2026-09-05).** This section is a *relative* A/B of one
> write-path change on one machine. It is **not** a source of absolute sparse
> throughput. Both numbers below are averages over a scenario in which only
> about a quarter of the operations actually evict (see the dilution note
> below), and the `p50_us=12.46` in the "after" line is the proof: the
> median operation does no eviction at all, so the mean is set entirely by the
> tail. For an absolute, eviction-normalized figure use
> [Sparse / Large-World Writes](#sparse--large-world-writes-eviction-normalized).

Command used for both runs:

```bash
./build/chunkdb_bench --ops 20000
```

Store config for the `sparse_world_writes` scenario (from
`BuildStoreConfig` in `bench/chunkdb_bench.cpp`): default geometry,
`durability=relaxed`, `wal_group_commit_updates=8`, `max_loaded_chunks=16384`,
writes uniformly spread over a +/-200000 block coordinate space.

Measured sparse scenario (`relaxed` durability):

- before (baseline): `sparse_world_writes ... ops_s=256.33 p50_us=2601.25 p95_us=10394.12 p99_us=11360.17`
- after the latest write-path update: `sparse_world_writes ... ops_s=625.79 p50_us=12.46 p95_us=7649.21 p99_us=9221.96`
- raw throughput ratio on that machine: `~2.44x` (`625.79 / 256.33`)

Additional sparse-path counters emitted by `chunkdb_bench` after the latest write-path update:

- `sparse_metrics evictions=4639 checkpoints=0 wal_batch_flushes=2708 unique_loaded_chunks=19999`

Dilution: 20000 operations touch 19999 distinct chunks but the cache holds
16384, so only `evictions=4639` operations (about 23%) pay the eviction path;
the other ~77% are ordinary in-cache writes costing tens of microseconds. The
throughput average therefore moves with the cache-size / fresh-chunk ratio and
with the cache state left behind by the preceding scenarios, not only with the
write path itself.

Normalizing the "after" run per eviction gives `31.96 s / 4639 = 6.9 ms` per
eviction. The "before" run **cannot** be normalized the same way: its eviction
count was never recorded. So `2.44x` is a raw ratio of two diluted averages,
and the corresponding per-eviction improvement is bounded but not pinned down:
it is `2.44x` only if both runs evicted equally often, and as low as ~`1.6x` if
"before" evicted at the ~5.1k-per-20k rate that
[KNOWN_LIMITATIONS.md](../KNOWN_LIMITATIONS.md) recorded for the same scenario
shape. Treat `2.44x` as "this change helped on this machine", not as a
measured speedup factor of the eviction path.

Interpretation:
- dominant cost in sparse writes remains eviction + WAL flush pressure under high chunk churn.
- the latest update reduced this cost without changing protocol semantics or durability semantics.

### Key Behavior Observed in This Run

- Direct warm-cache reads remain extremely fast.
- `chunk_reads_binary`/`CHUNKBIN` path is much more efficient than text chunk reads.
- Server-path results include expected protocol/socket overhead versus direct in-process access.
- Writes are still slower than direct point reads, but write-path throughput improved significantly in this optimization pass.
- Cold-start tail latency (`p95`/`p99`) remains significantly higher than warm-cache latency.

## Reproducible Benchmark Artifacts

Use the reproducibility script to generate a benchmark bundle with:
- exact git revision
- build/test logs
- host metadata
- benchmark outputs

Run locally:

```bash
scripts/bench/run_reproducible_benchmarks.sh
```

By default, generated bundles are written outside the source tree under
`${CHUNKDB_BENCH_OUTPUT_DIR:-${TMPDIR:-/tmp}/chunkdb-bench-runs}/reproducible/`.
Use `OUT_DIR` only when intentionally placing a reviewed bundle elsewhere.

Validation behavior in this entrypoint:
- runs smoke tests only (`ctest -L smoke --output-on-failure`) before benchmark execution;
- does not run full stress/crash matrices (those stay in dedicated test workflows/scripts).

Artifact layout is documented in:
- [bench/artifacts/README.md](../../bench/artifacts/README.md)

GitHub workflow support:
- `.github/workflows/benchmark-artifacts.yml`
- triggers:
  - manual (`workflow_dispatch`)
  - automatically on release publish

The workflow uploads a downloadable artifact bundle for verification/review.

## What These Benchmarks Measure

- request/operation latency and throughput for implemented chunk workloads
- relative cost differences between text and binary chunk transfer
- cold-vs-warm behavior (direct API suite)
- runtime overhead for full TCP/protocol path (server-path suite)
- server command latency percentiles (p50/p95/p99) for each measured scenario

## What These Benchmarks Do Not Measure

- replication/distributed behavior
- full transactional semantics across chunks
- full power-loss validation across all filesystems/devices
- all multi-client saturation patterns
- every production fault model
