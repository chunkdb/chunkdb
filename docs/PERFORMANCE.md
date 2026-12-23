# Performance

Measure throughput, latency, and memory with a workload that matches your chunkdb 2.0 deployment.

## Measurement method

| Workload | Measurement |
| --- | --- |
| Protocol requests | Requests/s, blocks/s, and p50/p95/p99 latency for point, chunk, and mixed operations. |
| Receive spinning | Requests/s, p50/p99 latency, and process CPU with and without [`--worker-recv-spin-us`](SERVER_FLAGS.md#connection-and-authentication). |
| Direct storage | Operations/s and latency for point reads and writes, whole chunks, and warm and cold access. |
| Sparse writes | Writes/s, milliseconds per eviction, and warm-up RSS growth per resident chunk for each durability mode. |
| Chunk scans | Page latency and elapsed time for warm and cold scans. |

Record the build, hardware, filesystem, workload settings, durability mode, and repeat count. Report direct storage and protocol results separately. Keep concurrency, geometry, data, and cache settings fixed across repeats. For steady-state sparse writes, fill the cache before the timed window and report the actual eviction count with throughput. See [Benchmark commands and counters](../bench/README.md).

## Figures for 2.0

Measured on an AMD Ryzen 5 4600H (6 cores, 12 threads) with a SATA SSD, Linux and a release build. The server and 16 client connections share the machine, each with one request in flight. The table has 128 × 128 chunks of 16 × 16 blocks with one 16-bit column. Medians of 3 runs with 200,000 requests in `relaxed`, and of 3 to 6 runs with 20,000 requests in `fsync-wal`.

- `world`: 76% block writes, 20% block reads, 2% whole-chunk writes and 2% area reads.
- `canvas`: 95% block writes and 5% area reads.
- `simulation`: half whole-chunk reads and half whole-chunk writes.

| Workload | Mode | Requests/s | p50 ms | p99 ms |
| --- | --- | ---: | ---: | ---: |
| world | `relaxed` | 132,530 | 0.05 | 0.25 |
| canvas | `relaxed` | 112,650 | 0.07 | 0.40 |
| simulation | `relaxed` | 117,118 | 0.06 | 0.35 |
| world | `fsync-wal` | 15,163 | 1.14 | 2.55 |
| canvas | `fsync-wal` | 13,208 | 1.18 | 1.92 |
| simulation | `fsync-wal` | 24,281 | 0.43 | 1.68 |

```bash
chunkdb_server_bench --server-mode spawn --port 0 --keyspace 2048 --clients 16 --server-workers 16 --pipeline 1 \
  --tests world,canvas,simulation --durability-mode relaxed --requests 200000
```

A subscriber of the whole table receives a change 0.15 ms after its write at p50 and 1.23 ms at p99 while 16 connections send 42,000 requests/s. [Watch delivery rate](design/WATCH_DELIVERY_RATE.md) has the method and higher rates.

Past runs are documented with their builds, settings, and results in the [performance measurement archive](releases/PERFORMANCE_HISTORY.md).

## Your workload

Cache size, chunk geometry, column widths, variable values, concurrency, and durability mode affect resource use.
Test realistic coordinate distributions and data sizes when choosing settings.
A sparse workload can exercise more filesystem entries and cold reads than a dense one.

Use [SHOW TABLE STATS](reference/chunks/table-stats.md) to compare `cache_bytes` before and after the run. The estimate updates on load, checkpoint, read-only refresh and release.

Warm-up process RSS also includes open WAL streams and memory retained by the allocator. Record both when sizing a cache.

See [Server flags](SERVER_FLAGS.md), [Durability](DURABILITY_CONTRACT.md), and [Limitations](KNOWN_LIMITATIONS.md).
