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

The `one` sequence repeatedly accesses regular chunk `(0,0,0)` in large chunk `(0,0,0)`. Both sides use the same populated maps. At the published size there are 256 large-chunk entries and 64 regular-chunk entries in the target container. The benchmark's fixed `profile seed` selects the block positions and the many-side sequence. The engine's coordinate hash seed comes from the OS once per process. The seeded replica takes that seed by default and accepts an explicit seed for replay. [Fixture and sequences](../../bench/chunk_map_bench.cpp), [seed initialization](../../src/coordinate_hash.cpp#L7).

The combined replica window computes the large coordinate with two floor divisions, acquires and releases each map's mutex once, looks up each key, copies each matching shared owner and drops both copies after accessing the marker. Hashing, bucket and node traversal, key comparisons and ownership bookkeeping all fit inside this window. Its map hits allocate no memory or perform file I/O, and the locks are uncontended. Timing reads the clock twice per 1,024-operation segment and twice per window. Both maps, nodes and ownership counters for the target tend to stay hot on `one`. The random sequence on `many` also touches unrelated buckets, nodes, owners and chunks. The old XOR produced aliases among the fixture's coordinates even before bucket reduction. Seeded mixing can shorten those chains on `many`, consistent with the observed gain there. [Replica maps](../../bench/chunk_map_bench.cpp#L253), [coordinate division](../../src/geometry.cpp#L187).

On a warm read/write store hit, the two cache lookups similarly take the registry and container locks in sequence and copy the two owners. The live-instance map is used on load and deletion, and misses alone reserve and allocate containers or load payloads. A hit also updates the shared access tick and stores it on the selected chunk. The read takes one shared chunk lock and reads presence and packed bits. The 15-bit result fits the small-string buffer on the measured build. The write takes one exclusive chunk lock and adds validation, scratch-byte edits, version and commit-time work, and one WAL frame append to that chunk's batch. Warm-up grows scratch and WAL buffers, the WAL barrier clears the batches while keeping capacity, and timed writes stay below flush and checkpoint thresholds. A version range extension can still incur I/O, and the per-write commit timestamp reads the clock. There is no file or network I/O on the ordinary point read hit in this fixture. [Registry and resident hit](../../src/chunk_cache.cpp#L106), [load and hit bookkeeping](../../src/chunk_cache.cpp#L262), [access tick](../../src/chunk_cache.cpp#L819), [block read](../../src/block_ops.cpp#L86), [block write](../../src/block_ops.cpp#L271), [commit clock](../../src/version_clock.cpp#L620), [WAL batch reuse](../../src/wal_writer.cpp#L639).

Each bit flip also finds the thread's existing feed producer in the thread-local registry, publishes its lower revision bound before taking a version, and clears it on exit. The clear checks for completion waiters. These atomic operations run in the benchmark with the feed inactive. The populated coordinate already has a cached index node. Every successful write stores its new revision on that node and raises the run's maximum with an atomic load and a compare-exchange if needed. Stable membership and present-block count avoid the index membership lock and count update. [Producer lookup](../../src/change_feed.cpp#L190), [bound publication and clear](../../src/change_feed.cpp#L1315), [completion waiter check](../../src/change_feed.cpp#L238), [index preparation](../../src/chunk_coordinate_index.cpp#L527), [revision publication](../../src/chunk_coordinate_index.cpp#L559), [run maximum](../../src/chunk_coordinate_index.cpp#L114).

The one-chunk lookup increase of 51.5 to 111.5 ns appears in the replica, which excludes the store's locks beyond the two map locks, load and eviction bookkeeping, and WAL work. The one-chunk read moves from 134.5 to 205.8 ns and the write from 1,831.5 to 1,899.5 ns. Their similar absolute increases are consistent with a shared lookup cost, and the write already spends more time on other work. The paired request-rate budgets measure the full workload, so their near-flat result can coexist with a regression on this one repeated key.

1. **Bucket-chain depth is the leading candidate for the process-to-process spread.** A seed changes the bucket index and the target's predecessors at both levels. On the measured GCC/libstdc++ implementation, these fast, `noexcept` hashers use uncached node hashes. For a successful lookup, libstdc++ hashes the query to select a bucket, then hashes the successor key to check the bucket boundary after each rejected node. The combined hit therefore does two query hashes plus one hash, bucket reduction, node traversal and comparison per predecessor across the two maps. The earlier cached-node-hash experiment fits this mechanism, and its many-side slowdown shows why the tradeoff needs both sides measured. The registry has more entries than the inner map, which alone says nothing about the origin's depth in either. [Hashers](../../include/chunkdb/types.hpp#L59), [registry map](../../include/chunkdb/chunk_store.hpp#L1927), [regular map](../../include/chunkdb/chunk_store.hpp#L1651).
2. **Mandatory mixing contributes a fixed cost even at the head of both buckets.** Each hash has three serial finalizer calls, including for a zero third axis, with two multiplications and three shift/XOR steps per call. The two query hashes alone total 12 source-level multiplications per hit. The instruction sequence in the source has no seed-dependent branch or memory access, so it does not explain a different number of operations between processes. [Mixer](../../include/chunkdb/types.hpp#L43).
3. **Comparison paths and placement can contribute at equal depth.** A predecessor whose `x` differs from the target fails immediately. With matching `x`, equality examines `y` and, when it matches too, `z`. Bucket and node addresses can also change cache-line reuse and conflicts. OS scheduling and process layout can move all stages together. [Coordinate equality](../../include/chunkdb/types.hpp#L13).

Run the following in at least three fresh processes, with `EXT4_BENCH_DIR` set to the benchmark's ext4 parent. Use the same Release compiler, lock mode and failpoint setting across comparisons. Both historical output files report `failpoints=on`.

```sh
taskset -c 2 ./build/chunkdb_chunk_map_bench --chunks 16384 --ops 204800 --runs 15 --data-dir "$EXT4_BENCH_DIR" --lookup-breakdown
```

- For depth, use the seeded `layout=full` rows. Compare `large_lookup` and `regular_lookup` with each map's `predecessors` across seeds, then check whether the combined one-side lookup follows. `occupants` counts the whole bucket. `keys` lists the predecessors in map iteration order, which follows the lookup chain on libstdc++. The full legacy rows expose the old hash's depth in the same fixture.
- For matched-depth map measurements, compare the seeded and legacy `layout=head` rows for each stage, including `combined_lookup`. Both variants use the same harness with only the target present and bucket counts set from the full fixture. Each hit has zero predecessors and the same equality path. Compare the full layouts separately when their depths and equality paths match. The archived 51.5 ns lookup is the end-to-end target. The archived result includes the old map's bucket traversal and its depth was unrecorded.
- For the arithmetic itself, compare both `coord_hash` summaries with `coord_control`, and check their spread across seeds. The three loops perform the same volatile coordinate loads, volatile result store and read, and checksum accumulation. The control returns the loaded `x` value. These are throughput estimates. The isolated stage medians cannot reconstruct the combined latency.
- For placement, compare the same map and hasher at different bucket indices with stable hash timing and matched ordered equality paths. Use the ordered `keys` to match the first differing axis at each position, or match the exact keys where possible. A repeatable residual localized to one map supports placement. Broad shifts suggest process noise, and a residual alone cannot establish cache misses.

To replay a seeded replica, set `REPLICA_HASH_SEED` to its reported decimal `replica_hash_seed`. In a replay run the read and write windows still use the engine's reported `coordinate_hash_seed`. Compare replayed map timings and bucket rows with the original replica.

```sh
taskset -c 2 ./build/chunkdb_chunk_map_bench --chunks 16384 --ops 204800 --runs 15 --data-dir "$EXT4_BENCH_DIR" --lookup-breakdown --replica-hash-seed "$REPLICA_HASH_SEED"
```

For the before/after record, repeat the original six-window command on the historical baseline and on any proposed production fix over several processes each. Also compare with a current-main build under the same settings, since the store path has changed since the original run. Compare the one- and many-side medians for lookup, read and write. The historical one-chunk lookup target is 51.5 ns, and the many-side figures check that the fix retains the gain there.

```sh
taskset -c 2 ./build/chunkdb_chunk_map_bench --chunks 16384 --ops 204800 --runs 15 --data-dir "$EXT4_BENCH_DIR"
```
