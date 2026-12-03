# Performance

Measure throughput, latency, and memory with a workload that matches your chunkdb 2.0 deployment.

## Measurement method

| Workload | Measurement |
| --- | --- |
| Protocol requests | Requests/s, blocks/s, and p50/p95/p99 latency for point, chunk, and mixed operations. |
| Receive spinning | Requests/s, p50/p99 latency, and process CPU with and without receive spinning. |
| Direct storage | Operations/s and latency for point reads and writes, whole chunks, and warm and cold access. |
| Sparse writes | Writes/s, milliseconds per eviction, and warm-up RSS growth per resident chunk for each durability mode. |
| Chunk scans | Page latency and elapsed time for warm and cold scans. |

Record the build, hardware, filesystem, workload settings, durability mode, and repeat count. Report direct storage and protocol results separately. Keep concurrency, geometry, data, and cache settings fixed across repeats. For steady-state sparse writes, fill the cache before the timed window and report the actual eviction count with throughput. See [Benchmark commands and counters](../bench/README.md).

Past runs are documented with their builds, settings, and results in the [performance measurement archive](releases/PERFORMANCE_HISTORY.md).

## Your workload

Cache size, chunk geometry, column widths, variable values, concurrency, and durability mode affect resource use.
Test realistic coordinate distributions and data sizes when choosing settings.
A sparse workload can exercise more filesystem entries and cold reads than a dense one.

Per-table cache accounting updates the charge with a relaxed atomic operation on admission, on a charge change during checkpoint or read-only refresh, and on release of the cached instance. The `chunkdb_large_world_bench` scenarios `evict-load` and `sparse-writes` include these paths and report the table's charge before and after the timed window.
Warm-up process RSS also includes open WAL streams and memory retained by the allocator. Record both when sizing a cache.

See [Server flags](SERVER_FLAGS.md), [Durability](DURABILITY_CONTRACT.md), and [Limitations](KNOWN_LIMITATIONS.md).
