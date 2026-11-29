# Performance

Recorded measurements describe their hardware, build, workload, and settings.
Use them to understand that workload rather than predict another application's throughput.

## Recorded results

[Measurement records](releases/PERFORMANCE_HISTORY.md) contain absolute throughput, latency, host details, and reproduction commands.
The records distinguish direct storage calls from protocol requests and synced writes from relaxed writes.
Each record names its date and build, and every record predates the 2.0 release: those marked before 2.0 or with legacy command syntax measure 0.1 and 1.x builds, the others development builds of 2.0.

## Your workload

Cache size, chunk geometry, column widths, variable values, concurrency, and durability mode affect resource use.
Test realistic coordinate distributions and data sizes when choosing settings.
A sparse workload can exercise more filesystem entries and cold reads than a dense one.

Per-table cache accounting adds one relaxed atomic read-modify-write when a cold load admits a chunk, one when a checkpoint or read-only refresh changes its charge, and one when eviction or another release destroys the cached instance. The accounting runs regardless of whether anyone requests stats. The `chunkdb_large_world_bench` scenarios `evict-load` and `sparse-writes` include these paths in their timed windows and report the table's charge before and after the window.

See [Server flags](SERVER_FLAGS.md), [Durability](DURABILITY_CONTRACT.md), and [Limitations](KNOWN_LIMITATIONS.md).
