# Coordinate hashing and large-chunk admission

Both coordinate hashers use the same nonlinear mixing function over all three signed axes, including a zero third axis.
A process seed is obtained once from the existing operating-system random source and captured by default-constructed hashers.
Seed initialization failure propagates before a map can use its hasher; there is no predictable fallback seed or random work during lookup.
The mixing function accepts a seed explicitly so distribution and collision-family checks can use fixed inputs.
Equality and coordinate ordering remain exact, and hashes are never persisted.

Stores sharing `StoreResources` also share a hard large-chunk container budget.
For regular-chunk capacity `L`, let `B = max(L - min(EvictionLowerWatermark(L), L), 1)`.
The container limit is `L + B + 1`, with overflow rejected while constructing the resource pool.
The final spare container allows an ordinary miss to load before regular-chunk eviction selects its victim.
This uses the existing cache setting and introduces no additional configuration flag.

Every new container reserves one place before publication in the large-chunk map or eviction ring.
Registered, constructing and retired containers consume the same budget until their last owner releases them.
Reservations keep their accounting owner alive and are released on allocation, load or publication failure.
An existing container remains accessible at the limit; a new miss fails immediately with the existing `BUSY` code and `reason=large_chunk_cache_full`.
The refusal allocates no producing revision and applies no mutation.
Metrics expose the shared current count, limit and cumulative refusals.

Registry publication rolls back as one unit if map or ring allocation fails.
A failed first load retires an empty container under the existing registry-then-container lock order.
A loader drops a retired owner before attempting a replacement, so it cannot block itself with its old reservation.
Capacity admission performs no directory I/O, global eviction pass or capacity wait while holding the large-chunk registry mutex.
Drop and shutdown release ordinary ownership without resetting counters still held by in-flight readers.
Maintenance preparation that checkpoints cold chunks uses bounded temporary off-cache state under its existing exclusive ownership and publication locks.
In particular, tombstone compaction does not acquire new cache admission after entering its durable publication phase or fence a healthy table for this known capacity refusal.
A background checkpoint keeps its chunk cached while it owns the chunk's files, so writes to that chunk remain container hits at the limit.
Maintenance workers look chunks up without loading them and never create containers; a cold chunk has no running checkpoint, so its off-cache preparation needs no checkpoint mark.

Fixed-seed tests cover signed extremes, zero third axes, the former two-axis collisions, three-axis collision families and bucket distribution for both key types.
Lifecycle tests cover shared limits across tables, live and retired owners, allocation and load failure, empty-container retirement, drop and recovery, refusal identity and metrics, and a background checkpoint paused without the chunk lock at the limit.
Each regression is checked against the corresponding broken behavior.
Release warnings-as-errors, the full test suite, GCC compilation and independent review precede a ready pull request.

## Measurements

`chunkdb_chunk_map_bench` with 16,384 loaded chunks, 15 runs each of main ddf7673 and this change at 0f63538, on Linux: AMD Ryzen 5 4600H, ext4, GCC 15.2 Release ([main](../../bench/artifacts/manual-runs/chunk-key-cache-20261112-linux-main.txt), [this change](../../bench/artifacts/manual-runs/chunk-key-cache-20261112-linux-branch.txt), [conditions](../../bench/artifacts/manual-runs/chunk-key-cache-20261112-linux-metadata.txt)).
Across many chunks the two lookups take 261.5 ns before and 234.4 ns after, a read 555.2 and 518.7 ns, a write 2,605.0 and 2,550.1 ns.
In one chunk the two lookups take 51.5 ns before and 111.5 ns after, a read 134.5 and 205.8 ns, a write 1,831.5 and 1,899.5 ns.
The one-chunk cost depends on the process seed: two more processes measured 97.6 and 72.2 ns for the lookups and 207.6 and 176.6 ns for a read.
The mixing function replaces the old XOR of shifted integer hashes, so even a hot, first-in-bucket key pays for the mixing on every lookup.
Storing the hash code in each node was measured and not adopted: one-chunk lookups took 76.7 and 75.7 ns, lookups across many chunks 291.0 and 297.4 ns.
The paired hot-path budget of the same window met no regression criterion: relaxed medians changed by +0.36% (world, 57,325 to 57,531 requests per second), +0.97% (canvas, 49,877 to 50,362) and +0.61% (simulation, 51,124 to 51,436), 15 pairs.

### One-chunk lookup investigation (#324)

The `one` sequence repeatedly accesses regular chunk `(0,0,0)` in large chunk `(0,0,0)`. Both sides use the same populated maps. At the published size there are 256 large-chunk entries and 64 regular-chunk entries in the target container. The benchmark's fixed `profile seed` selects the block positions and the many-side sequence. The coordinate hash seed comes from the OS once per process, and all fresh stores and replica maps in that process use it. [Fixture and sequences](../../bench/chunk_map_bench.cpp), [seed initialization](../../src/coordinate_hash.cpp#L7).

The combined replica window computes the large coordinate with two floor divisions, acquires and releases each map's mutex once, looks up each key, copies each matching shared owner and drops both copies after accessing the marker. Hashing, bucket and node traversal, key comparisons and ownership bookkeeping all fit inside this window. Its map hits allocate no memory or perform file I/O, and the locks are uncontended. Timing reads the clock twice per 1,024-operation segment and twice per window. Both maps, nodes and ownership counters for the target tend to stay hot on `one`. The random sequence on `many` also touches unrelated buckets, nodes, owners and chunks. The old XOR produced aliases among the fixture's coordinates even before bucket reduction. Seeded mixing can shorten those chains on `many`, consistent with the observed gain there. [Replica maps](../../bench/chunk_map_bench.cpp#L253), [coordinate division](../../src/geometry.cpp#L187).

On a warm read/write store hit, the two cache lookups similarly take the registry and container locks in sequence and copy the two owners. The live-instance map is used on load and deletion, and misses alone reserve and allocate containers or load payloads. A hit also updates the shared access tick and stores it on the selected chunk. The read takes one shared chunk lock and reads presence and packed bits. The 15-bit result fits the small-string buffer on the measured build. The write takes one exclusive chunk lock and adds validation, scratch-byte edits, version and commit-time work, and one WAL frame append to that chunk's batch. Warm-up grows scratch and WAL buffers, the WAL barrier clears the batches while keeping capacity, and timed writes stay below flush and checkpoint thresholds. A version range extension can still incur I/O, and the per-write commit timestamp reads the clock. There is no file or network I/O on the ordinary point read hit in this fixture. [Registry and resident hit](../../src/chunk_cache.cpp#L106), [load and hit bookkeeping](../../src/chunk_cache.cpp#L262), [access tick](../../src/chunk_cache.cpp#L819), [block read](../../src/block_ops.cpp#L86), [block write](../../src/block_ops.cpp#L271), [commit clock](../../src/version_clock.cpp#L620), [WAL batch reuse](../../src/wal_writer.cpp#L639).

The one-chunk lookup increase of 51.5 to 111.5 ns appears in the replica, which excludes the store's locks beyond the two map locks, load and eviction bookkeeping, and WAL work. The one-chunk read moves from 134.5 to 205.8 ns and the write from 1,831.5 to 1,899.5 ns. Their similar absolute increases are consistent with a shared lookup cost, and the write already spends more time on other work. The paired request-rate budgets measure the full workload, so their near-flat result can coexist with a regression on this one repeated key.

1. **Bucket-chain depth is the leading candidate for the process-to-process spread.** A seed changes the bucket index and the target's predecessors at both levels. On the measured GCC/libstdc++ implementation, these fast, `noexcept` hashers use uncached node hashes. For a successful lookup, libstdc++ hashes the query to select a bucket, then hashes the successor key to check the bucket boundary after each rejected node. The combined hit therefore does two query hashes plus one hash, bucket reduction, node traversal and comparison per predecessor across the two maps. The earlier cached-node-hash experiment fits this mechanism, and its many-side slowdown shows why the tradeoff needs both sides measured. The registry has more entries than the inner map, which alone says nothing about the origin's depth in either. [Hashers](../../include/chunkdb/types.hpp#L59), [registry map](../../include/chunkdb/chunk_store.hpp#L1927), [regular map](../../include/chunkdb/chunk_store.hpp#L1651).
2. **Mandatory mixing contributes a fixed cost even at the head of both buckets.** Each hash has three serial finalizer calls, including for a zero third axis, with two multiplications and three shift/XOR steps per call. The two query hashes alone total 12 source-level multiplications per hit. The instruction sequence in the source has no seed-dependent branch or memory access, so it does not explain a different number of operations between processes. [Mixer](../../include/chunkdb/types.hpp#L43).
3. **Bucket and node placement can contribute at equal depth.** Changing the bucket index or the addresses of the nodes traversed can change cache-line reuse and conflicts. The one-side working set is small, so chain length is a stronger initial explanation. OS scheduling and process layout can also move all stages together. The issue's timings and the saved logs do not identify which map dominates or how much of the residual comes from placement.

Run the following in at least three fresh processes, with `EXT4_BENCH_DIR` set to the benchmark's ext4 parent. Use the same Release compiler, lock mode and failpoint setting across comparisons. Both historical output files report `failpoints=on`.

```sh
taskset -c 2 ./build/chunkdb_chunk_map_bench --chunks 16384 --ops 204800 --runs 15 --data-dir "$EXT4_BENCH_DIR" --lookup-breakdown
```

- Compare `large_lookup` and `regular_lookup` with each map's `predecessors` across process seeds. `occupants` counts the whole bucket, including entries after the hit. `predecessors` uses map iteration order, which follows the bucket's chain on libstdc++. If a level's median rises with its own predecessor count and the combined one-side lookup follows it, that supports chain depth at that level. Stable isolated stages alongside a changing combined lookup would weaken that explanation.
- Compare `coord_hash` across the same processes and compare the combined one-side lookup at seeds where both targets have zero predecessors. A flat hash-only series as the map stages vary supports a fixed arithmetic contribution. Compare the zero-predecessor combined result with the historical baseline to see how much of the gap survives without traversal. The hash-only loop gives throughput on the same coordinate stream. Isolated stages overlap different work, so their medians cannot be added or subtracted to reconstruct the combined latency.
- Compare processes with the same predecessor counts, different bucket indices and stable `coord_hash`. A reproducible residual localized to one map is evidence for placement, while broad shifts across stages suggest process noise. A residual by itself does not establish cache misses.

For the before/after record, repeat the original six-window command on the historical baseline and on any proposed production fix over several processes each. Also compare with a current-main build under the same settings, since the store path has changed since the original run. Compare the one- and many-side medians for lookup, read and write. The historical one-chunk lookup target is 51.5 ns, and the many-side figures check that the fix retains the gain there.

```sh
taskset -c 2 ./build/chunkdb_chunk_map_bench --chunks 16384 --ops 204800 --runs 15 --data-dir "$EXT4_BENCH_DIR"
```
