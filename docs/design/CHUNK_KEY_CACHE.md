# Coordinate hashing and large-chunk admission

Both coordinate hashers use the same nonlinear mixing function over all three signed axes, including a zero third axis.
A process seed is obtained once from the existing operating-system random source. Three distinct axis salts and the mixed, rotated contribution for zero `z` are derived once from that seed and copied into each default-constructed hash functor.
Seed initialization failure propagates before a map can use its hasher; there is no predictable fallback seed or random work during lookup.
Both hashers accept an explicit seed and derive its salts at construction for fixed-input distribution and collision-family checks.
Equality and coordinate ordering remain exact, and hashes are never persisted.

Both resident registries use a flat slot array. The home-bucket count grows lazily at half occupancy. The array can also expand to fit overflow entries at the same home-bucket count. Each slot holds the full seeded hash, the exact coordinate and the chunk owner. The chunk objects are allocated separately and keep their addresses when slots move.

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
Maintenance workers look up resident chunks for ordinary checkpoint jobs. A queued WAL compaction can reload an evicted chunk through the normal cache admission limits. If admission fails, its replayable WAL stays in place.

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

In the default 2D profile, the `one` sequence repeatedly accesses regular chunk `(0,0,0)` in large chunk `(0,0,0)`. Both sides use the same populated maps. At the published size there are 256 large-chunk entries and 64 regular-chunk entries in the target container. The benchmark's fixed `profile seed` selects the block positions and the many-side sequence. The engine's coordinate hash seed comes from the OS once per process. The seeded replica takes that seed by default and accepts an explicit seed for replay. [Fixture and sequences](../../bench/chunk_map_bench.cpp), [seed initialization](../../src/coordinate_hash.cpp#L7).

The combined replica window computes the large coordinate, acquires and releases each map's mutex once, looks up each key, copies each matching shared owner and drops both copies after accessing the marker. The default 2D coordinate conversion uses two floor divisions. Hashing, probing, key comparisons and ownership bookkeeping all fit inside this window. Its map hits allocate no memory or perform file I/O, and the locks are uncontended. Timing reads the clock twice per 1,024-operation segment and twice per window. The target's entries and ownership counters tend to stay hot on `one`. The random sequence on `many` also touches unrelated entries, owners and chunks. The old XOR produced aliases among the fixture's coordinates even before bucket reduction. Seeded mixing shortened the chains in the node-based benchmark, consistent with the observed gain there. [Replica maps](../../bench/chunk_map_bench.cpp#L276), [coordinate conversion](../../src/geometry.cpp#L187).

On a warm read/write store hit, the two cache lookups similarly take the registry and container locks in sequence and copy the two owners. The live-instance map is used on load and deletion, and misses alone reserve and allocate containers or load payloads. A hit also updates the shared access tick and stores it on the selected chunk. The read takes one shared chunk lock and reads presence and packed bits. The 15-bit result fits the small-string buffer on the measured build. The write takes one exclusive chunk lock and adds validation, scratch-byte edits, version and commit-time work, and one WAL frame append to that chunk's batch. Warm-up grows scratch and WAL buffers, the WAL barrier clears the batches while keeping capacity, and timed writes stay below flush and checkpoint thresholds. A version range extension can still incur I/O, and the per-write commit timestamp reads the clock. There is no file or network I/O on the ordinary point read hit in this fixture. [Registry and resident hit](../../src/chunk_cache.cpp#L106), [load and hit bookkeeping](../../src/chunk_cache.cpp#L262), [access tick](../../src/chunk_cache.cpp#L819), [block read](../../src/block_ops.cpp#L86), [block write](../../src/block_ops.cpp#L271), [commit clock](../../src/version_clock.cpp#L620), [WAL batch reuse](../../src/wal_writer.cpp#L639).

Each bit flip also finds the thread's existing feed producer in the thread-local registry, publishes its lower revision bound before taking a version, and clears it on exit. The clear checks for completion waiters. These atomic operations run in the benchmark with the feed inactive. The populated coordinate already has a cached index node. Every successful write stores its new revision on that node and raises the run's maximum with an atomic load and a compare-exchange if needed. Stable membership and present-block count avoid the index membership lock and count update. [Producer lookup](../../src/change_feed.cpp#L190), [bound publication and clear](../../src/change_feed.cpp#L1315), [completion waiter check](../../src/change_feed.cpp#L238), [index preparation](../../src/chunk_coordinate_index.cpp#L527), [revision publication](../../src/chunk_coordinate_index.cpp#L559), [run maximum](../../src/chunk_coordinate_index.cpp#L114).

The one-chunk lookup increase of 51.5 to 111.5 ns appears in the replica, which excludes the store's locks beyond the two map locks, load and eviction bookkeeping, and WAL work. The one-chunk read moves from 134.5 to 205.8 ns and the write from 1,831.5 to 1,899.5 ns. Their similar absolute increases are consistent with a shared lookup cost, and the write already spends more time on other work. The paired request-rate budgets measure the full workload, so their near-flat result can coexist with a regression on this one repeated key.

1. **Bucket-chain depth is the leading candidate for the process-to-process spread.** A seed changes the bucket index and the target's predecessors at both levels. On the measured GCC/libstdc++ implementation, these fast, `noexcept` hashers use uncached node hashes. For a successful lookup, libstdc++ hashes the query to select a bucket, then hashes the successor key to check the bucket boundary after each rejected node. The combined hit therefore does two query hashes plus one hash, bucket reduction, node traversal and comparison per predecessor across the two maps. The earlier cached-node-hash experiment fits this mechanism, and its many-side slowdown shows why the tradeoff needs both sides measured. The registry has more entries than the inner map, which alone says nothing about the origin's depth in either. [Hashers](../../include/chunkdb/types.hpp#L59), [registry map](../../include/chunkdb/chunk_store.hpp#L1927), [regular map](../../include/chunkdb/chunk_store.hpp#L1651).
2. **Mandatory mixing contributes a fixed cost even at the head of both buckets.** On a4417503, each hash had three serial finalizer calls, including for a zero third axis, with two multiplications and three shift/XOR steps per call. The two query hashes alone total 12 source-level multiplications per hit. The mixer uses the same operations for every seed.
3. **Comparison paths and placement can contribute at equal depth.** A predecessor whose `x` differs from the target fails immediately. With matching `x`, equality examines `y` and, when it matches too, `z`. Bucket and node addresses can also change cache-line reuse and conflicts. OS scheduling and process layout can move all stages together. [Coordinate equality](../../include/chunkdb/types.hpp#L13).

Run the following in at least three fresh processes, with `EXT4_BENCH_DIR` set to the benchmark's ext4 parent. Use the same Release compiler, lock mode and failpoint setting across comparisons. Both historical output files report `failpoints=on`.

```sh
taskset -c 2 ./build/chunkdb_chunk_map_bench --chunks 16384 --ops 204800 --runs 15 --data-dir "$EXT4_BENCH_DIR" --lookup-breakdown
```

- For depth in the node-based controls, use the seeded `layout=full` rows. Compare `large_lookup` and `regular_lookup` with each map's `predecessors` across seeds, then check whether the combined one-side lookup follows. `occupants` counts the whole bucket. `keys` lists the predecessors in map iteration order, which follows the lookup chain on libstdc++. The full legacy rows expose the old hash's depth in the same fixture. After the switch to flat registries, use `--lookup-seed` for flat probe depths and comparisons with the node controls.
- For matched-depth map measurements, compare the seeded and legacy `layout=head` rows for each stage, including `combined_lookup`. Both variants use the same harness with only the target present and bucket counts set from the full fixture. Each hit has zero predecessors and the same equality path. Compare the full layouts separately when their depths and equality paths match. The archived 51.5 ns lookup is the end-to-end target. The archived result includes the old map's bucket traversal and its depth was unrecorded.
- For the arithmetic itself, compare both `coord_hash` summaries with `coord_control`, and check their spread across seeds. The three loops perform the same volatile coordinate loads, volatile result store and read, and checksum accumulation. The control returns the loaded `x` value. These are throughput estimates. The isolated stage medians cannot reconstruct the combined latency.
- For placement, compare the same map and hasher at different bucket indices with stable hash timing and matched ordered equality paths. Use the ordered `keys` to match the first differing axis at each position, or match the exact keys where possible. A repeatable residual localized to one map supports placement. Broad shifts suggest process noise, and a residual alone cannot establish cache misses.

To replay a seeded replica with the same mixer revision, set `REPLICA_HASH_SEED` to its reported decimal `replica_hash_seed`. In a replay run the read and write windows still use the engine's reported `coordinate_hash_seed`. Compare replayed map timings and bucket rows with the original replica.

```sh
taskset -c 2 ./build/chunkdb_chunk_map_bench --chunks 16384 --ops 204800 --runs 15 --data-dir "$EXT4_BENCH_DIR" --lookup-breakdown --replica-hash-seed "$REPLICA_HASH_SEED"
```

For the before/after record, repeat the original six-window command on the historical baseline and on any proposed production fix over several processes each. Also compare with a current-main build under the same settings, since the store path has changed since the original run. Compare the one- and many-side medians for lookup, read and write. The historical one-chunk lookup target is 51.5 ns, and the many-side figures check that the fix retains the gain there.

```sh
taskset -c 2 ./build/chunkdb_chunk_map_bench --chunks 16384 --ops 204800 --runs 15 --data-dir "$EXT4_BENCH_DIR"
```

#### Results on main at a4417503

Linux x86-64, AMD Ryzen 5 4600H (6 cores, 12 threads), GCC 15.2.0 with libstdc++, Release, ext4, pinned to one CPU. The two measured commands above use the 16,384-chunk fixture with and without `--lookup-breakdown`, with three fresh processes each and the default OS seeding. All runs used profile seed 135, relaxed durability, `chunk_lock_mode=shared-mutex`, `failpoints=on`, and checkpoints off. Each timing cell is the process's reported median of 15 runs in ns/op. Each window measures 204,800 operations in 1,024-operation segments. An operation in the hash and control windows is one loop iteration. The spread is the minimum to maximum of the three process medians at the reported precision.

| One-chunk breakdown (ns/op) | Process 1 | Process 2 | Process 3 | Spread |
| --- | ---: | ---: | ---: | ---: |
| Large lookup, seeded full | 47.1 | 73.6 | 51.9 | 47.1–73.6 |
| Regular lookup, seeded full | 34.0 | 34.0 | 34.0 | 34.0–34.0 |
| Combined lookup, seeded full | 84.7 | 118.3 | 85.7 | 84.7–118.3 |
| Large lookup, legacy full | 26.6 | 26.6 | 26.6 | 26.6–26.6 |
| Regular lookup, legacy full | 24.8 | 24.8 | 24.6 | 24.6–24.8 |
| Combined lookup, legacy full | 52.2 | 52.2 | 52.2 | 52.2–52.2 |
| Large lookup, seeded head | 37.2 | 37.3 | 36.7 | 36.7–37.3 |
| Regular lookup, seeded head | 34.0 | 34.0 | 34.0 | 34.0–34.0 |
| Combined lookup, seeded head | 72.6 | 72.7 | 72.8 | 72.6–72.8 |
| Large lookup, legacy head | 26.0 | 26.6 | 25.2 | 25.2–26.6 |
| Regular lookup, legacy head | 25.6 | 25.0 | 24.8 | 24.8–25.6 |
| Combined lookup, legacy head | 51.7 | 51.6 | 51.6 | 51.6–51.7 |
| Coordinate hash, seeded | 6.5 | 6.5 | 6.5 | 6.5–6.5 |
| Coordinate hash, legacy | 2.8 | 2.8 | 2.8 | 2.8–2.8 |
| Coordinate control | 2.7 | 2.7 | 2.7 | 2.7–2.7 |

The engine and replica seeds agree within each breakdown process. In process order they are `5112720426223292363`, `6453775615100427814`, and `9473890466481957045`. The six-window command does not report its seeds, and its process numbers are independent of the breakdown processes.

Each bucket cell gives **index / occupants / predecessors** as integer counts, with index starting at zero. The large map has 257 buckets and the regular map has 127 in all four variants. The last column gives the three component ranges in the same order.

| Map and layout | Process 1 | Process 2 | Process 3 | Spread |
| --- | ---: | ---: | ---: | ---: |
| Large, seeded full | 87 / 2 / 1 | 47 / 4 / 3 | 72 / 3 / 1 | 47–87 / 2–4 / 1–3 |
| Regular, seeded full | 4 / 2 / 0 | 33 / 1 / 0 | 124 / 1 / 0 | 4–124 / 1–2 / 0–0 |
| Large, legacy full | 0 / 8 / 2 | 0 / 8 / 2 | 0 / 8 / 2 | 0–0 / 8–8 / 2–2 |
| Regular, legacy full | 0 / 4 / 1 | 0 / 4 / 1 | 0 / 4 / 1 | 0–0 / 4–4 / 1–1 |
| Large, seeded head | 87 / 1 / 0 | 47 / 1 / 0 | 72 / 1 / 0 | 47–87 / 1–1 / 0–0 |
| Regular, seeded head | 4 / 1 / 0 | 33 / 1 / 0 | 124 / 1 / 0 | 4–124 / 1–1 / 0–0 |
| Large, legacy head | 0 / 1 / 0 | 0 / 1 / 0 | 0 / 1 / 0 | 0–0 / 1–1 / 0–0 |
| Regular, legacy head | 0 / 1 / 0 | 0 / 1 / 0 | 0 / 1 / 0 | 0–0 / 1–1 / 0–0 |

The seeded full large map's ordered predecessors are `(9,6,0)` in process 1, `(15,14,0)`, `(14,2,0)`, `(7,4,0)` in process 2, and `(14,15,0)` in process 3. In every process the legacy full large map has `(6,3,0)`, `(4,2,0)`, and the legacy full regular map has `(4,2,0)`. Every listed predecessor differs from the target first at `x`.

| Command and window (ns/op) | Process 1 | Process 2 | Process 3 | Spread |
| --- | ---: | ---: | ---: | ---: |
| With breakdown, one lookup pair | 85.3 | 117.4 | 85.4 | 85.3–117.4 |
| With breakdown, many lookup pairs | 235.3 | 239.9 | 240.4 | 235.3–240.4 |
| With breakdown, lookup many minus one | 149.4 | 121.6 | 154.7 | 121.6–154.7 |
| With breakdown, one read | 213.4 | 246.4 | 216.2 | 213.4–246.4 |
| With breakdown, many reads | 653.5 | 654.4 | 653.1 | 653.1–654.4 |
| With breakdown, read many minus one | 439.0 | 409.1 | 434.6 | 409.1–439.0 |
| With breakdown, one write | 1,983.5 | 2,020.7 | 1,999.1 | 1,983.5–2,020.7 |
| With breakdown, many writes | 2,675.4 | 2,682.9 | 2,693.6 | 2,675.4–2,693.6 |
| With breakdown, write many minus one | 685.4 | 661.2 | 695.6 | 661.2–695.6 |
| Original, one lookup pair | 72.6 | 71.8 | 72.8 | 71.8–72.8 |
| Original, many lookup pairs | 236.8 | 237.1 | 238.6 | 236.8–238.6 |
| Original, lookup many minus one | 164.1 | 165.3 | 165.9 | 164.1–165.9 |
| Original, one read | 200.2 | 203.6 | 203.0 | 200.2–203.6 |
| Original, many reads | 653.0 | 655.5 | 655.4 | 653.0–655.5 |
| Original, read many minus one | 451.0 | 452.1 | 452.7 | 451.0–452.7 |
| Original, one write | 1,944.6 | 1,951.8 | 1,963.3 | 1,944.6–1,963.3 |
| Original, many writes | 2,663.4 | 2,678.7 | 2,677.2 | 2,663.4–2,678.7 |
| Original, write many minus one | 724.0 | 728.5 | 713.4 | 713.4–728.5 |

The many-minus-one rows are medians of paired run differences. The original one-chunk lookup pair is 20.3–21.3 ns/op above the archived 51.5 ns/op. With breakdown enabled the ordinary lookup window is 33.8–65.9 ns/op above that baseline and within 0.9 ns/op of the seeded full combined stage in the same process. The original many-chunk lookup pair is 22.9–24.7 ns/op below the archived 261.5 ns/op, and close to the 234.4 ns/op first recorded with seeded hashing. The current store read and write medians include intervening store changes.

#### What the comparisons isolate

- **The largest observed swing across seeds tracks the large-map chain.** With three large-map predecessors, process 2 takes 73.6 ns/op for that stage, up 21.7–26.5 ns/op from the two processes with one predecessor. The regular map has zero predecessors and takes 34.0 ns/op in all three. The combined seeded full lookup rises by 32.6–33.6 ns/op in process 2. The full and target-only fixtures differ by 12.1, 45.6 and 12.9 ns/op for the combined lookup. These differences include both traversal and layout changes. Every rejected node exits equality at `x`, and libstdc++ also hashes a successor and reduces its hash to check the bucket boundary.
- **A roughly 21 ns/op gap persists in the target-only fixtures.** At zero predecessors in both maps, seeded minus legacy is 10.7–11.5 ns/op for large lookup, 8.4–9.2 ns/op for regular lookup and 20.9–21.2 ns/op for the combined lookup. This matched-depth gap is close to the 20.3–21.3 ns/op regression seen in the original command. The arithmetic loop is 3.8 ns/hash above its control for seeded and 0.1 ns/hash for legacy, identical across the three processes at the reported precision. These loops measure throughput. They cannot tell how much of the roughly 21 ns gap is on the lookup's dependent hash and bucket-selection path, and their medians cannot be added to recover combined latency.
- **Depth and occupancy alone cannot explain the regression.** The legacy full fixture reaches 52.2 ns/op with two large and one regular predecessor. Its depth pair differs from every seeded full row, so only the head layouts provide a matched-depth seeded/legacy comparison. Seeded regular lookup is the same at zero predecessors with one or two occupants. The stable hash-loop and head medians rule out a large seed-dependent change in measured hash throughput as the main source of the observed spread. The repeated-key lookup gap is present in the replica, outside the store's read and write work.
- **The first sample confounds placement with process variation.** Processes 1 and 3 match in depth and first differing axis, with different predecessor keys, bucket positions and occupancies. Their large lookup medians differ by 4.8 ns/op and their combined medians by 1.0 ns/op. Each seed was observed in one process. The original command's three similar one-side medians are close to the seeded head results, and that command omits the bucket paths.

#### Seed replays on main at a4417503

Linux x86-64, AMD Ryzen 5 4600H, GCC 15.2.0 with libstdc++, Release, ext4, pinned to one CPU. Each fresh process used the command below. The fixture, warm-up, profile seed and run count match the first measurement. The replay argument changes the replica's seed. Engine reads and writes use a separate OS seed and do not enter the paired lookup comparison.

```sh
taskset -c 2 ./build/chunkdb_chunk_map_bench --chunks 16384 --ops 204800 --runs 15 --data-dir "$EXT4_BENCH_DIR" --lookup-breakdown --replica-hash-seed "$REPLICA_HASH_SEED"
```

Four adjacent process pairs replayed process 1's seed (`5112720426223292363`, A) and process 3's seed (`9473890466481957045`, B). All bucket rows, including the ordered predecessor keys, reproduced the original paths for their seed. Both seeded full layouts have one large and zero regular predecessors. The large predecessor differs from the target first at `x` in both. The regular lookup and the fresh head layouts provide controls.

Each cell in a pair column is B minus A at the reported precision, in ns/op, using the median of 15 runs from each process. The order columns give the median paired difference for the two pairs in each order. The 95% percentile interval enumerates all 256 ordered resamples of four whole pairs with replacement, taking the median paired difference for each resample. At this sample size the interval endpoints coincide with the observed range. A zero-width interval means the four reported differences tied.

| Lookups (ns/op) | Pair 1 A→B | Pair 2 B→A | Pair 3 A→B | Pair 4 B→A | Median | Range and 95% interval | A first | B first |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Seeded full, large | −0.1 | 0.9 | 0.3 | 0.3 | 0.3 | [−0.1, 0.9] | 0.10 | 0.60 |
| Seeded full, regular | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | [0.0, 0.0] | 0.00 | 0.00 |
| Seeded full, combined | −0.1 | −0.3 | 1.4 | −0.3 | −0.2 | [−0.3, 1.4] | 0.65 | −0.30 |
| Seeded head, large | 0.0 | −0.1 | 0.0 | −0.2 | −0.05 | [−0.2, 0.0] | 0.00 | −0.15 |
| Seeded head, regular | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | [0.0, 0.0] | 0.00 | 0.00 |
| Seeded head, combined | 0.1 | 0.1 | 0.1 | −0.1 | 0.1 | [−0.1, 0.1] | 0.10 | 0.00 |
| Legacy full, large | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | [0.0, 0.0] | 0.00 | 0.00 |
| Legacy full, regular | 0.1 | 0.4 | −0.1 | −0.1 | 0.0 | [−0.1, 0.4] | 0.00 | 0.15 |
| Legacy full, combined | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | [0.0, 0.0] | 0.00 | 0.00 |
| Legacy head, large | 0.0 | 0.0 | −0.1 | −0.1 | −0.05 | [−0.1, 0.0] | −0.05 | −0.05 |
| Legacy head, regular | 0.1 | −0.1 | −0.3 | 0.4 | 0.0 | [−0.3, 0.4] | −0.10 | 0.15 |
| Legacy head, combined | 0.0 | 0.2 | 0.1 | −0.1 | 0.05 | [−0.1, 0.2] | 0.05 | 0.05 |
| Ordinary one-chunk lookup pair | 0.0 | −0.4 | 0.8 | −0.1 | −0.05 | [−0.4, 0.8] | 0.40 | −0.25 |

The original 4.8 ns/op large-stage difference does not reproduce as a stable placement effect. Both seeds' large medians are near 47 ns/op in three pairs and jump together to 51.1 and 52.0 ns/op in pair 2. That pair also contains B's 70.0 ns/op large-stage and 119.8 ns/op combined-stage maxima, against minima of 46.7 and 83.9. A's largest regular-stage maximum is 53.7 ns/op in pair 1 with a median of 34.0. The ordinary one-chunk lookup peaks at 121.1 ns/op in pair 3 despite that process's 86.2 ns/op median. The reduction includes these runs. Isolated seeded and legacy hash medians stay at 6.5 and 2.8 ns/op. The control is 2.7 ns/op except for B in pair 3 at 2.4. The order-group differences are small and have opposite directions for large and combined lookup. These replays support ordinary process/run variation for the original matched-depth spread. A smaller placement effect is possible at this resolution, and the record has no hardware counter measurements to attribute it to cache misses.

The deep seed (`6453775615100427814`) was replayed in two more fresh processes. The populated large bucket is index 47 of 257 in all three processes, with four occupants and three predecessors in the same order. The populated regular bucket is index 33 of 127 and contains only the target. The fresh replicas have the same bucket indices and counts, and one occupant per bucket. Subtract the fresh replica's median from the populated replica's median and divide by the three additional large-map predecessors for an average cost over this chain. All timings below are in ns/op.

| Process | Large full / head | Large Δ / per predecessor | Regular full / head | Combined full / head | Combined Δ / per predecessor |
| --- | ---: | ---: | ---: | ---: | ---: |
| Original process 2 | 73.6 / 37.3 | 36.3 / 12.1 | 34.0 / 34.0 | 118.3 / 72.7 | 45.6 / 15.2 |
| Deep replay 1 | 78.2 / 37.3 | 40.9 / 13.6 | 34.0 / 34.0 | 118.7 / 72.3 | 46.4 / 15.5 |
| Deep replay 2 | 73.5 / 37.4 | 36.1 / 12.0 | 34.0 / 34.0 | 118.7 / 72.7 | 46.0 / 15.3 |

The repeatable ~46 ns/op end-to-end penalty works out to about 15 ns per large-map predecessor for this fixture. The isolated large stage attributes about 12–14 ns to each on average, and the regular stage is flat. Independent stage medians do not sum to the combined result. The full-versus-fresh delta includes changes in allocation and occupancy, so a same-map relink is still needed to isolate traversal from layout. The earlier 105.8 ns/op head-combined maximum was isolated. Seeded head-combined run medians span 71.3–73.2 ns/op in the two deep-seed replays and 71.3–76.6 ns/op across all ten replays.

#### Six-window comparison of the parallel mixer

Linux x86-64, AMD Ryzen 5 4600H, GCC 15.2.0 with libstdc++, Release, ext4, CPU 2 pinned. Main `0036448d` and the parallel-mixer branch `bdcf7f06` each ran in four fresh processes. Main ran first in pairs 1 and 3 and the branch ran first in pairs 2 and 4. All processes reported `shared-mutex`, failpoints on and relaxed durability. This measurement predates the follow-up that caches the derived process salts.

```sh
taskset -c 2 ./build/chunkdb_chunk_map_bench --chunks 16384 --ops 204800 --runs 15 --data-dir "$EXT4_BENCH_DIR"
```

Each cell gives the median over **all 15 runs / 8 `many-first` runs / 7 `one-first` runs**, in ns/op. These are medians of the `ns_per_op` field, which itself is the segment median for a run. The separate `window_mean_ns_per_op` field includes stalls and is excluded from this reduction. The order labels describe the two sides of each metric inside a run.

| Pair | Build | Lookup one | Lookup many | Read one | Read many | Write one | Write many |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Main | 72.8 / 72.8 / 72.2 | 242.8 / 242.5 / 242.8 | 207.8 / 206.05 / 208.4 | 659.3 / 655.5 / 664.3 | 1968.8 / 1968.35 / 1971.2 | 2680.8 / 2682 / 2672.1 |
| 1 | Branch | 62.1 / 62 / 62.3 | 222.3 / 221.95 / 222.3 | 192.5 / 194.05 / 192.1 | 648.5 / 653.65 / 644.3 | 1936.8 / 1935.5 / 1937.6 | 2684.5 / 2679.8 / 2686 |
| 2 | Main | 72.6 / 72.6 / 72.8 | 238.4 / 240.35 / 235.5 | 207.3 / 206.9 / 207.3 | 658.4 / 658.35 / 658.4 | 1959.2 / 1958.8 / 1959.8 | 2678.1 / 2682.65 / 2673.7 |
| 2 | Branch | 90.3 / 91.9 / 89.9 | 226.8 / 225.65 / 226.8 | 220.3 / 219.95 / 220.3 | 653.6 / 651.85 / 653.6 | 1998.4 / 1998.75 / 1998.4 | 2680.5 / 2680.3 / 2680.5 |
| 3 | Main | 94.1 / 97.5 / 93.7 | 239.6 / 242 / 239.2 | 234.8 / 235.25 / 234.8 | 656.8 / 655.75 / 662.5 | 2006.5 / 2007.75 / 2006.5 | 2676.9 / 2683.3 / 2674.5 |
| 3 | Branch | 74.2 / 75.65 / 74.1 | 229.7 / 229.95 / 229.7 | 205.9 / 205.55 / 208.4 | 650.4 / 649.6 / 653.6 | 1970.2 / 1971.2 / 1965.2 | 2692.4 / 2693.8 / 2687.4 |
| 4 | Main | 106 / 106 / 106 | 238.3 / 243.75 / 234.9 | 235.5 / 234.25 / 236.9 | 657.4 / 655.6 / 658.2 | 2017.3 / 2017.25 / 2017.4 | 2684.2 / 2685.3 / 2675.9 |
| 4 | Branch | 75.9 / 75.8 / 76 | 232.6 / 234.45 / 228.8 | 204.9 / 204.65 / 205.8 | 647 / 646.25 / 651.1 | 2009.6 / 2005.4 / 2010.9 | 2697.8 / 2700.5 / 2694.1 |

Subtract the main process median from the branch process median within each pair and window order. The last two columns give the medians grouped by process launch order. The pair is the sample unit. The range is the minimum and maximum of the four paired differences, and two pairs per launch order give limited evidence for an order effect.

| Window (ns/op) | Window order | Pair 1 | Pair 2 | Pair 3 | Pair 4 | Median | Range | Main process first | Branch process first |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Lookup one | All | −10.7 | 17.7 | −19.9 | −30.1 | −15.3 | [−30.1, 17.7] | −15.3 | −6.2 |
| Lookup one | Many first | −10.8 | 19.3 | −21.85 | −30.2 | −16.33 | [−30.2, 19.3] | −16.33 | −5.45 |
| Lookup one | One first | −9.9 | 17.1 | −19.6 | −30 | −14.75 | [−30, 17.1] | −14.75 | −6.45 |
| Lookup many | All | −20.5 | −11.6 | −9.9 | −5.7 | −10.75 | [−20.5, −5.7] | −15.2 | −8.65 |
| Lookup many | Many first | −20.55 | −14.7 | −12.05 | −9.3 | −13.38 | [−20.55, −9.3] | −16.3 | −12 |
| Lookup many | One first | −20.5 | −8.7 | −9.5 | −6.1 | −9.1 | [−20.5, −6.1] | −15 | −7.4 |
| Read one | All | −15.3 | 13 | −28.9 | −30.6 | −22.1 | [−30.6, 13] | −22.1 | −8.8 |
| Read one | Many first | −12 | 13.05 | −29.7 | −29.6 | −20.8 | [−29.7, 13.05] | −20.85 | −8.28 |
| Read one | One first | −16.3 | 13 | −26.4 | −31.1 | −21.35 | [−31.1, 13] | −21.35 | −9.05 |
| Read many | All | −10.8 | −4.8 | −6.4 | −10.4 | −8.4 | [−10.8, −4.8] | −8.6 | −7.6 |
| Read many | Many first | −1.85 | −6.5 | −6.15 | −9.35 | −6.33 | [−9.35, −1.85] | −4 | −7.93 |
| Read many | One first | −20 | −4.8 | −8.9 | −7.1 | −8 | [−20, −4.8] | −14.45 | −5.95 |
| Write one | All | −32 | 39.2 | −36.3 | −7.7 | −19.85 | [−36.3, 39.2] | −34.15 | 15.75 |
| Write one | Many first | −32.85 | 39.95 | −36.55 | −11.85 | −22.35 | [−36.55, 39.95] | −34.7 | 14.05 |
| Write one | One first | −33.6 | 38.6 | −41.3 | −6.5 | −20.05 | [−41.3, 38.6] | −37.45 | 16.05 |
| Write many | All | 3.7 | 2.4 | 15.5 | 13.6 | 8.65 | [2.4, 15.5] | 9.6 | 8 |
| Write many | Many first | −2.2 | −2.35 | 10.5 | 15.2 | 4.15 | [−2.35, 15.2] | 4.15 | 6.43 |
| Write many | One first | 13.9 | 6.8 | 12.9 | 18.2 | 13.4 | [6.8, 18.2] | 13.4 | 12.5 |

The branch's fastest lookup row, 61.8 ns/op, comes from pair 1. Its process median is 62.1, with order medians of 62.0 and 62.3. Both orders recur in the middle band (pairs 3 and 4, 73.8–78.1 ns/op) and the slow band (pair 2, 89.8–94.0 ns/op). The gap between the fastest row and the pooled branch median of 75.8 ns/op is primarily between processes. Each process reuses one OS seed while building fresh maps every run. A different bucket chain or placement is consistent with the process bands and earlier seed replays. The six-window command recorded neither seeds nor bucket paths, so the bands cannot be assigned a depth or tied to cache misses.

Across the four pairs, the branch is faster on lookup many and read many in every pair. Write many is 2.4–15.5 ns/op slower on the all-run medians, with a paired median of 8.65 ns/op, about 0.3%. The increase is consistent in the `one-first` subset. Lookup one improves in three pairs and is slower in pair 2 under both window orders. The six windows mix depths, placements and seeds. They cannot isolate the serial mixer's contribution or establish a 19 ns/op residual at zero predecessors. The fastest branch process median remains 10.6 ns/op above the historical 51.5 ns/op target, and its depth is unknown.

#### Second six-window comparison

The same Linux x86-64 Ryzen 5 4600H, GCC 15.2.0 libstdc++ Release, ext4, pinned CPU and six-window command above compared main `0036448d` with `d447a3bd`. Main ran first in pairs 1 and 3. The branch included the process salt cache and diagnostic modes, with its original registry load policy. The command did not enable diagnostics. `profile seed=135` controls the operation sequence. Neither the process or replica coordinate hash seed nor either bucket path was printed. The blank seed column in the process summary reflects the missing field.

| Pair | Build | One median [min, max] (ns/op) | One, many first / one first | Many median (ns/op) |
| --- | --- | ---: | ---: | ---: |
| 1 | Main | 71.8 [71.3, 77.5] | 71.75 / 72.1 | 238.3 |
| 1 | Branch | 96.2 [95.9, 97.5] | 96.15 / 96.4 | 233.1 |
| 2 | Main | 85.2 [84.2, 92.1] | 85.15 / 85.2 | 234.8 |
| 2 | Branch | 62.4 [61.4, 69.2] | 61.95 / 62.9 | 229.9 |
| 3 | Main | 72.8 [71.8, 73.1] | 72.8 / 72.9 | 234.7 |
| 3 | Branch | 63.8 [61.0, 69.3] | 62.15 / 65.6 | 231.1 |
| 4 | Main | 73.0 [72.5, 90.4] | 73.0 / 73.0 | 241.5 |
| 4 | Branch | 90.0 [89.7, 105.6] | 89.95 / 90.0 | 226.2 |

All 15-run medians agree with the benchmark summaries. Pooling the 60 segment-median rows per build gives 72.9 and 79.5 ns/op for lookup one. The pooled values compress the two bands. Pair differences for lookup one are +24.4, −22.8, −9.0 and +17.0 ns/op, with a median of +4.0. Lookup many improves in all four pairs by 3.6–15.3 ns/op. The low-band process medians are 71.8–73.0 on main and 62.4–63.8 on the branch, with medians of 72.8 and 63.1. The high band is 12.4 ns/op above the low-band median on main and 26.9–33.1 ns/op above it on the branch. Window order can move a process median by up to 3.45 ns/op here. It leaves the two bands distinct, including for process launches in either order. A seed-dependent chain is consistent with these bands and with the earlier controlled replay. These eight processes cannot be assigned to particular seeds or depths.

Legacy used a deterministic hash for this fixture, so changing the process seed could not create a new legacy bucket path. The earlier populated legacy replica still had two large-map predecessors and one regular-map predecessor. The historical 51.5 ns/op result did not record its bucket paths. A collision is also cheaper to traverse when the successor hash takes the legacy integer path.

#### Remaining lookup costs

1. **Bucket traversal and placement have the strongest evidence for the process bands.** Each map uses `find` under its lock, followed by a copy of the matching shared owner. The seeded hash changes the bucket slot, which entries share a chain, and which node links and cache lines are read. On libstdc++ every predecessor can add a successor hash and bucket check. The earlier seeded and legacy replicas had the same entry counts and 257 and 127 buckets, with the same load factors at each level. The parallel mixer leaves the container, growth policy and insertion order intact. Bucket identity and chain can still differ at equal capacity. The earlier matched-depth replays did not establish a stable placement effect for the two tested seeds.
2. **At zero predecessors, test query hashing and the bucket reduction operand separately.** The stateful functor is stored in the map object. The old seeded functor reads one word and runs three dependent finalizers. The parallel mixer reads three salts and runs independent finalizers, rotates and XORs. Legacy uses integer hashes, shifts and XOR, with a zero-`z` fast path and no seed loads. Default seeded maps copy salts at construction. Lookups follow no added store pointer or process seed indirection. Both hashers use the same coordinate comparisons and runtime bucket modulus on libstdc++. Legacy supplies zero for the origin. Seeded hashing generally supplies a wide dividend and a different bucket index. Operand-dependent division latency is possible before the first bucket load. The ordinary timings are insufficient to distinguish that latency from hashing or memory stalls.
3. **Map object and node placement can still matter at the head.** The stateful functor grows the map header relative to legacy, changing the offsets of metadata such as the bucket array pointer and count. The two maps are members of the store and of the large chunk. The normal object and shared-pointer indirections exist for both hashers. Different bucket slots, metadata addresses or allocator placement can put the same logical hit on different cache lines. Source inspection establishes the access shape. It cannot determine which lines miss or which branches mispredict. The hot target repeats, and the code uses the same equality checks and no explicit prefetch for either hasher. [Replica lookups](../../bench/chunk_map_bench.cpp), [coordinate hashers](../../include/chunkdb/types.hpp), [store lookups](../../src/chunk_cache.cpp), [map members](../../include/chunkdb/chunk_store.hpp).

The opt-in query-hash mode runs the following command for each seed. `hash=previous` uses the a4417503 seeded mixer, `hash=seeded` uses the candidate, and `hash=legacy` uses the pre-seeding XOR. The previous control can replay the recorded seeds after the production hash changes.

```sh
taskset -c 2 ./build/chunkdb_chunk_map_bench --chunks 16384 --ops 204800 --runs 15 --data-dir "$EXT4_BENCH_DIR" --lookup-breakdown --lookup-query-hash --replica-hash-seed "$REPLICA_HASH_SEED"
```

Within a hasher and layout, both modes use the same `unordered_map` instances and entries through heterogeneous `find`. The live query calls the normal hasher, and the precomputed query reads the same full hash from a volatile slot filled before timing. The hashers still compute stored-node hashes on demand on libstdc++. Both modes use hash reduction, coordinate equality, geometry conversion in the combined stage, the same locks and the same owner copying. The hasher order rotates each run and the first mode alternates. Check the schedule in `query_hash_order` and the depths and ordered predecessors in `query_bucket`. Start with `layout=head` for matched depths. For each stage, `hash=previous-minus-legacy` and `hash=seeded-minus-legacy` report live and precomputed gaps. The `query_hash=paired-saving` rows report the median, minimum and maximum of live gap minus precomputed gap calculated within each run. The precomputed gap can include modulo latency, differing bucket placement or benchmark overhead.

Three more modes probe the first node of the same target-only map using the standard bucket iterator. `modulo-full` reduces the original precomputed hash. `modulo-small` reduces the bucket index itself, a small congruent dividend. `bucket-index` uses that same index directly. Each reads its input from a volatile slot and takes the same locks, checks the exact key and copies the same owners. The benchmark checks that the modulo selects the map's actual bucket. The three modes rotate independently of the hasher's position across runs. `full-minus-small` and `small-minus-index` summarize within-run differences for each hasher. The first estimates the effect of the dividend, and the second estimates the remaining modulus cost in this probe. The seeded-minus-legacy and previous-minus-legacy `bucket-index` rows compare direct probes without query hashing or reduction. The bucket iterator is a diagnostic path with different library code from `find`, so its timings cannot be subtracted directly from the normal `find` timing.

#### Lower registry load and fixed-seed comparison

The registry and per-large-chunk cache both use `std::unordered_map`. In the measured libstdc++ implementation a hit follows the bucket's chain in order and rehashes each successor as needed to check whether it is still in the bucket. The earlier controlled deep chain was in the registry. Lower its growth threshold from 1.0 to 0.5. The inner maps already held 64 entries in 127 buckets in this fixture. Keeping their growth policy avoids growing a bucket array in every large chunk. There is no new work in `find`, no new request-path lock, clock read or syscall, and no eager allocation. Cold insertions pay for a larger registry bucket array and may rehash at different points. At 256 resident large chunks the new threshold needs at least 512 bucket slots. Compared with the measured 257 slots, that is at least about 2 KiB of additional bucket pointers on the measured 64-bit library, with the exact allocation set by its growth policy.

With uniformly distributed independent hashes, the expected number of other registry entries in the target bucket falls from 255/257 to at most 255/512 at this size. This reduces the opportunity for predecessors. Rehashing can put a particular seed at a greater or smaller depth, and a remaining deep chain still pays for traversal. Switching to a different table layout would also change its memory footprint and erase, rehash and iteration behavior. The evidence supports the registry density change. It cannot yet quantify how often the tail affects real request mixes. Repeated access to one target measures sustained hot-key cost for one placement. The `many` lookup improved in all eight six-window pairs and exercises more keys, which shows the hot-key cost and the aggregate can move differently.

Use the same fixed list when comparing revisions. This example uses the same Linux, GCC and CPU settings. The mode rebuilds fresh replicas for each timed sample, reuses the one and many sequences, alternates window order, and rotates seed and variant order across runs. It runs in memory with no store and no OS hash seed. `current` uses the built seeded mixer and the registry's current maximum load factor. `previous-load` uses the same mixer with the old threshold. `previous-mixer` uses the serial mixer with the old threshold. The in-process controls compare the two changes independently of any other differences between server builds.

```bash
seeds=()
for seed in $(seq 0 31); do seeds+=(--lookup-seed "$seed"); done
taskset -c 2 ./build/chunkdb_chunk_map_bench --chunks 16384 --ops 204800 --runs 15 "${seeds[@]}"
```

Match `lookup_seed` rows on the seed to compare both windows and their two bucket paths. On the historical node-only build the one-chunk classes were zero, one and at least two total predecessors. Compare `current` and `previous-load` for how many seeds move to shorter registry chains and how the many-key window changes. The ordinary output gives the process and replica hash seeds for later replay.

#### Measurements on main at b640c329

Linux x86-64, AMD Ryzen 5 4600H, GCC 15.2.0 with libstdc++, Release, ext4, CPU 2 pinned. Eight fresh processes ran the first command with OS-selected seeds. One process ran the second command with the three original replay seeds. All processes exited successfully. Both commands use 16,384 chunks and 204,800 operations per window, timed in 1,024-operation segments. Each timing is the median of 15 run medians. The ranges below are extrema of run medians. The store-backed command reports relaxed durability, `shared-mutex`, failpoints on and checkpoints off. The fixed-seed command uses in-memory replicas with no store warm-up or write windows, so its absolute times belong to that harness.

```sh
taskset -c 2 ./build/chunkdb_chunk_map_bench --chunks 16384 --ops 204800 --runs 15 --data-dir "$EXT4_BENCH_DIR"
taskset -c 2 ./build/chunkdb_chunk_map_bench --chunks 16384 --ops 204800 --runs 15 \
    --lookup-seed 5112720426223292363 --lookup-seed 6453775615100427814 --lookup-seed 9473890466481957045
```

| Process | Coordinate and replica seed | Lookup one median [min, max] (ns/op) | Lookup many median (ns/op) |
| --- | --- | ---: | ---: |
| 1 | `17716690828081017824` | 64.7 [61.5, 65.3] | 241.0 |
| 2 | `12796350044006608839` | 95.4 [94.8, 97.4] | 238.3 |
| 3 | `15556960458989805549` | 84.5 [82.3, 86.7] | 235.7 |
| 4 | `12407586555635945923` | 62.8 [61.9, 69.4] | 241.3 |
| 5 | `17098244125777213773` | 62.8 [61.9, 69.3] | 235.3 |
| 6 | `690005850372185971` | 64.9 [61.0, 65.3] | 235.2 |
| 7 | `2473280046981886654` | 84.5 [82.4, 89.5] | 241.4 |
| 8 | `5808812925619540994` | 64.1 [60.6, 67.0] | 235.0 |

Five of eight process medians fall in the 62.8–64.9 ns/op band. Under the same below-70 ns/op definition, two of four branch processes in the second comparison and one of four in the first comparison fell in the fast band. These are small, independent process samples. The eight new processes report their seeds but have no bucket records, so the timing bands cannot be assigned depths from those runs alone.

Each fixed-seed cell is **one / many ns/op (large / regular predecessors for `one`)**. The populated registry has 256 entries, with 823 buckets under `current` and 257 under both controls. The extra 566 bucket pointers occupy about 4.4 KiB on the measured 64-bit library. The target's inner map has 64 entries in 127 buckets in every variant.

| Replay seed | Current | Previous load | Previous mixer |
| --- | ---: | ---: | ---: |
| `5112720426223292363` | 58.2 / 131.3 (0/0) | 70.5 / 139.3 (1/0) | 82.8 / 152.2 (1/0) |
| `6453775615100427814` | 75.6 / 133.2 (0/1) | 106.3 / 139.9 (2/1) | 114.1 / 154.4 (3/0) |
| `9473890466481957045` | 70.7 / 133.1 (1/0) | 58.7 / 140.4 (0/0) | 82.9 / 154.9 (1/0) |

Against the old load policy with the same mixer, the first two seeds lose one and two registry predecessors and save 12.3 and 30.7 ns/op. The third gains one predecessor and costs 12.0 ns/op more. All three `many` medians improve. Across the zero-depth rows, 58.2–58.7 ns/op is 6.7–7.2 ns/op above the historical 51.5 ns/op target. Single-predecessor examples take 70.5–75.6 ns/op, about 12–17 ns/op above the respective no-predecessor timings. The comparison at 1/0 for the first seed and old load factor measures 12.3 ns/op saved with the parallel mixer at matched depth. Its bucket and predecessor placement can still differ. There is no two-predecessor row. A linear estimate of about 82–94 ns/op for two predecessors uses the measured single-predecessor costs and is consistent with the old-load three-predecessor result. It is a projection for the replica.

#### Registry layout and remaining tradeoffs

At b640c329 both registries used `std::unordered_map`. GCC 15.2 libstdc++ stores separately allocated nodes holding a forward link and a key/owner pair. Its bucket array points to the node before each nonempty bucket's first node. For these fast `noexcept` hashers, `__cache_default` disables the stored hash in `bits/hashtable.h`. The lookup reduces the query hash modulo the bucket count, follows the bucket link, and compares the exact key (`x` first). `_M_find_before_node` follows the next link after a rejection. Unless the chain ends, the boundary test recomputes the successor's hash and reduces it to check its bucket. The measured predecessor penalty includes those dependent loads and operations. The timing does not isolate cache misses. [Hashers and equality](../../include/chunkdb/types.hpp#L8).

- **Object stability.** Point lookup copies the outer owner under its lock before using the container, and copies the inner owner under the container lock. Retirement compares the pinned outer owner and marks it retired so a racing loader can retry. Eviction pins the regular owner across WAL work, then reacquires the lock, finds it again, and checks identity and owner count before erase. The live-instance registry compares the stored instance pointer, and the WAL stream pool keys entries by `chunk.get()`. The required stable addresses are those of the chunk objects. The callers examined do not use map slot addresses after growth or unlock. A flat map can move the `shared_ptr` values and preserve pointee identity. [Lookup](../../src/world_read.cpp#L49), [retirement](../../src/chunk_cache.cpp#L131), [loader](../../src/chunk_cache.cpp#L251), [eviction pin](../../src/eviction.cpp#L239), [eviction recheck](../../src/eviction.cpp#L321), [live identity](../../src/chunk_cache.cpp#L154), [WAL stream identity](../../src/wal_stream_pool.cpp#L452).
- **Iteration and erase.** Eviction walks a separate coordinate ring and sorts refill candidates by recorded tick. Backup collects coordinates in ordered sets. The barrier, feed flush, WAL close and coordinate-index refresh collect owners and keys under locks before processing them. They require complete enumeration. Cache publication rolls back registry insertion by key if ring publication fails, and regular insertion by its iterator while the same container lock remains held and no intervening insertion into that map occurs. Retirement and eviction erase the matching entry under their existing locks. A replacement must preserve these rollback, enumeration and lock semantics. Longer probe chains, tombstone cleanup or backward shifts can extend erase time under those locks. [Eviction scan](../../src/eviction.cpp#L118), [refill order](../../src/eviction.cpp#L166), [backup names](../../src/backup_create.cpp#L246), [backup coordinates](../../src/backup_create.cpp#L296), [barrier](../../src/barrier.cpp#L886), [feed](../../src/feed_slots.cpp#L787), [WAL close](../../src/wal_stream_pool.cpp#L510), [coordinate index](../../src/coordinate_index_store.cpp#L275), [outer rollback](../../src/chunk_cache.cpp#L114), [inner rollback](../../src/chunk_cache.cpp#L307), [outer erase](../../src/eviction.cpp#L411), [inner erase](../../src/eviction.cpp#L345).
- **Flat or open-addressed layout.** Contiguous probe metadata can reject fingerprints before loading keys, and nearby entries replace the linked-node walk. Collisions still require probes and exact key comparison. Erase, resize and iteration need testing under cache churn as well as warm hits. On the measured 64-bit layout the nominal entry payload is 40 bytes (24-byte coordinate and 16-byte owner). Current nodes add an 8-byte link plus bucket pointers, about 74 bytes per registry entry and 64 bytes per inner entry at the measured sizes before allocator overhead. A flat layout at 75% occupancy with one metadata byte per slot needs about 55 bytes per entry before overhead. At 50% it needs about 82 bytes. The chunk objects and control blocks are separate in either design. Full scans can visit empty slots in a flat layout, whereas this linked layout enumerates live nodes. [Map members](../../include/chunkdb/chunk_store.hpp#L1665), [large allocation](../../src/chunk_cache.cpp#L118), [regular allocation](../../src/chunk_cache.cpp#L287), [full traversal](../../src/wal_writer.cpp#L949).
- **Stored hashes or an inline first slot.** Caching a full hash adds one machine word per node. In libstdc++ the cached path checks that hash before the key and uses it for the bucket-boundary check. It can save mixing and full key comparisons, with the linked loads still present. The earlier stored-hash experiment increased `many` latency in this design note's first measurement. An inline first entry removes a node allocation and indirection at the head of a nonempty bucket. A full 40-byte slot in every bucket at 0.5 load uses at least 80 bytes per live entry before overflow storage or metadata. A compact tag or pointer uses less space but still needs a separate key or owner load on a match. Overflow remains possible in either case.

#### Expected chain distribution and disposition

With `n` live entries, `B` buckets and uniform independent bucket choices, a uniformly selected resident key has an expected `(n − 1) / (2B)` predecessors. Each colliding pair contributes one predecessor across the two resident keys, independent of their order in the chain. The measured registry size gives 255 / (2 × 823) = **0.155** expected registry predecessors, down from **0.496** at 257 buckets. The full 64-entry inner map contributes 63 / (2 × 127) = **0.248**, for **0.403** total. At exactly 0.5 load the expectation per map stays below 0.25. The default 65,536-chunk capacity with 8 × 8 geometry corresponds to about 1,024 full containers in a dense single-table cache, or about 65,536 singly occupied containers in a sparse one, before admission headroom. With the registry cap their expected registry depths are at most 0.250 in both cases. The sparse inner map has zero predecessors. The dense inner map at 127 buckets contributes 0.248. Further lowering the registry cap to 0.25 would halve its cap-based expectation, while doubling the minimum bucket slots at the same occupancy. [Capacity default](../../include/chunkdb/server_defaults.hpp#L9), [geometry](../../include/chunkdb/geometry.hpp#L21), [container admission headroom](../../src/store_resources.cpp#L39), [registry policy](../../src/chunk_store.cpp#L444).

For the measured 256- and 64-entry maps, model the number of peers as binomial with `n − 1` trials and probability `1/B`. Given `k` peers, the rank of a randomly chosen resident key in its bucket is uniform from zero to `k`. Combining the two modeled ranks independently gives about **68% zero, 25% one, 6% two and 1% three or more** predecessors, versus about **50%, 32%, 13% and 5%** with the old registry size. The model describes uniformly sampled resident keys. Applying it to a fixed key across seeds also assumes exchangeable placement, and the real maps share a seed. The three selected replays and eight ordinary processes do not measure a production depth distribution. In this model roughly one third of lookups still see a predecessor. The deeper tail is smaller.

The node-based seed sweep shows a zero-depth cost near 58 ns/op and the six-window runs retain 235.0–241.4 ns/op across many chunks. The historical one-chunk target remains 51.5 ns/op.

#### Flat registry experiment

The initial insertion allocates two home buckets. Power-of-two growth keeps the ratio of live entries to home buckets at or below 0.5. A lookup masks the unchanged seeded hash to choose its home and checks the exact coordinate on a full hash match. Insertion searches at most `min(16, home buckets / 2)` consecutive slots. A short guard region allows runs to extend past the last home without wrapping. Each home records which later slots contain entries that probed from it. Lookup follows only those offsets after checking the home slot, including when erase left a hole. Entries that cannot fit in their probe window occupy the packed tail of the same array. An AVL tree on `(hash, coordinate)` indexes the tail and handles identical full hashes in logarithmic time. [Registry](../../include/chunkdb/detail/flat_chunk_registry.hpp).

Primary erase clears the entry and its displacement bit and unlinks it from the live list in constant time. Overflow erase updates the AVL tree in logarithmic time and moves at most one surviving entry to keep the tail packed. Both erase paths are allocation-free and leave no tombstones. Iterator erase returns the next live entry. Engine point erases skip successor lookup. Empty iteration is constant-time, and full scans follow the live primary list and overflow tree regardless of retained capacity. The array retains its allocation after erase for reuse.

Home-bucket growth builds a replacement under the admission lock and publishes it after all allocations succeed. It reuses the stored hashes. Overflow growth leaves the home-bucket count fixed and reserves one-eighth of the current array capacity in additional slots, rounded down with a minimum of four slots where the allocator limit permits. One overflow insertion can relocate the primary region. Subsequent inserts amortize that cost across the additional capacity. Moving or copying owners during either growth path preserves chunk identity.

##### Cache call sites

| Call sites | Slot lifetime, order and lock requirements |
| --- | --- |
| [Point lookup](../../src/world_read.cpp#L49), [outer admission and ring rollback](../../src/chunk_cache.cpp#L115) | Each hit copies the owner under its lock. Admission holds the outer lock across insertion, growth and ring publication. If publication fails, rollback erases by coordinate before unlocking. |
| [Inner admission](../../src/chunk_cache.cpp#L263), [publication and rollback](../../src/chunk_cache.cpp#L316), [live identity](../../src/chunk_cache.cpp#L163) | A read-only miss discards the lookup iterator when it unlocks to load. Insertion and any growth take place with the container lock held. The insertion iterator can be reused for rollback because subsequent publication work touches only the separate live-instance registry and eviction candidates. The deleter checks instance identity through a separate leaf lock. |
| [Empty-container retirement](../../src/chunk_cache.cpp#L140), [test extraction](../../src/chunk_cache.cpp#L206) | Retirement pins the expected container and erases under the outer and container locks. Test extraction copies the regular owner before erasing under the container lock. |
| [Eviction refill](../../src/eviction.cpp#L118), [victim pin](../../src/eviction.cpp#L239), [post-WAL recheck and erase](../../src/eviction.cpp#L321), [empty-container cleanup](../../src/eviction.cpp#L400) | Refill uses a separate ring, borrows slot values only with their locks held and sorts candidates by access tick. Eviction carries owners across WAL work and finds the victim again under the container lock before checking identity, recency and owner count. Container cleanup traverses a coordinate list and uses the key for ring removal before erasing the slot. Engine erase sites erase point results rather than cursors in a registry traversal. |
| [Backup enumeration and pin](../../src/backup_create.cpp#L249), [backup regular scan and lookup](../../src/backup_create.cpp#L312), [feed baseline](../../src/table_catalog.cpp#L674) | Backup uses ordered sets for both levels and consumes its outer iterator before unlocking. The resident regular iterator is used under the container lock. Feed baseline also collects coordinates in a set. |
| [WAL barrier](../../src/barrier.cpp#L886), [feed sync](../../src/feed_slots.cpp#L787), [WAL reopen and shutdown](../../src/wal_writer.cpp#L949), [WAL stream close](../../src/wal_stream_pool.cpp#L510), [coordinate-index refresh](../../src/coordinate_index_store.cpp#L275) | Full scans copy keys and owners under the appropriate locks before downstream processing. Each entry participates regardless of scan order. The WAL stream pool identifies a resident chunk by its [object address](../../src/wal_stream_pool.cpp#L502). |

##### Benchmark method

The fixed-seed command includes `flat` alongside the historical `current` node control at the same seeds, entry counts, insertion order and query sequences. Flat depth is slot displacement from the home bucket. On a displaced lookup the bit mask can skip intervening slots. The distribution rows separate depths 0, 1, 2, 3 or more, and the tree-indexed tail (`overflow`). The ordinary six-window lookup replica uses both flat registries. The opt-in `--lookup-breakdown` and `--lookup-query-hash` retain their node-based controls.

For each seed, `lookup_registry` compares the full outer fixture and the target's inner fixture. Depth-specific hits repeat a resident key at exact depth 0, 1 or 2, using the same key for both layouts when one has that depth in both. Natural rows identify the key and report `available=0` when the populated fixture has no hit at that depth. The separate `fixture=controlled` uses the same three keys in both layouts. It selects keys that share a home in each layout with the production seeded hash, so all three depths have times even with a one-entry natural fixture.

Insert measures loading a fresh registry with prebuilt owners and includes growth. Erase measures a locked find and point erase in fixture order for both layouts. Iteration reports ns per locked pass when full, after eviction down to one entry, and after eviction of the last entry. The `entries` field is the starting size for all three. Bytes per entry accounts for allocated flat slot capacity or live allocator requests from a separate node replay, excluding map objects, chunk objects, control blocks and allocator overhead. The `lookup_registry_tail` stress row forces a common home for 32 locked overflow insertions at 16,384 home buckets. It reports the allocation before and after the burst, the relocation count, the time for the growth insertion, and the mean time per burst insertion, each timing summarized across runs.

##### Measurements on main `0d37ebbf` and flat `ae9584f7`

Linux x86-64, AMD Ryzen 5 4600H, GCC 15.2.0, Release, one pinned logical CPU. The six-window command ran in six alternating pairs of fresh processes, starting with main in odd-numbered pairs. Each process used its OS-selected seed for the store and replica. The fixed-seed command ran once on each build. All processes exited successfully. Both commands used 16,384 chunks and 204,800 operations per lookup window, timed in 1,024-operation segments. A process or seed timing summarizes 15 runs. The six-window store used relaxed durability, `shared-mutex`, failpoints on, and checkpoints off.

```sh
taskset -c "$CPU" chunkdb_chunk_map_bench --chunks 16384 --ops 204800 --runs 15 --data-dir "$BENCH_DIR"
taskset -c "$CPU" chunkdb_chunk_map_bench --chunks 16384 --ops 204800 --runs 15 \
    --lookup-seed 5112720426223292363 --lookup-seed 6453775615100427814 --lookup-seed 9473890466481957045
```

Six-window process medians are in paired run order. Positive paired savings mean the flat build took less time.

| Window | Main (ns/op) | Flat (ns/op) | Median paired saving (ns/op) |
| --- | --- | --- | ---: |
| Lookup one | 61.1, 64.2, 75.3, 64.2, 74.1, 66.5 | 53.5, 53.1, 53.9, 53.1, 53.1, 53.1 | 12.25 |
| Lookup many | 228.8, 229.1, 230.3, 235.7, 227.1, 231.8 | 173.3, 175.2, 172.8, 178.6, 173.0, 173.4 | 56.30 |
| Read one | 196.3, 196.7, 210.1, 197.1, 213.9, 196.2 | 172.5, 171.1, 170.9, 175.7, 172.3, 170.5 | 25.65 |
| Read many | 653.5, 652.5, 655.0, 651.0, 652.5, 655.3 | 504.2, 491.7, 504.6, 512.6, 506.6, 499.5 | 149.85 |
| Write one | 1940.1, 1949.0, 1960.2, 1930.3, 1980.4, 1939.6 | 1947.3, 1945.0, 1954.3, 1944.2, 1949.0, 1957.8 | −1.60 |
| Write many | 2679.4, 2689.4, 2677.2, 2672.7, 2688.3, 2677.6 | 2534.3, 2534.6, 2533.6, 2536.4, 2525.6, 2532.8 | 144.95 |

Both lookup windows, both read windows and write many improve in all six pairs. Write one moves in both directions with a median paired difference of 1.6 ns/op, about 0.08%. The spread of one-chunk lookup process medians narrows from 14.2 to 0.8 ns/op across the six process seeds.

Fixed-seed cells give **one / many ns/op**. Node depth is the outer / inner predecessor count for `one` on both builds. The flat target is at its home slot in both registries on all three seeds.

| Replay seed | Main `current` | Branch `current` | Branch `flat` | Node depth |
| --- | ---: | ---: | ---: | ---: |
| `5112720426223292363` | 58.4 / 133.0 | 57.8 / 134.3 | 39.1 / 99.9 | 0 / 0 |
| `6453775615100427814` | 76.4 / 134.1 | 76.9 / 131.5 | 39.1 / 97.0 | 0 / 1 |
| `9473890466481957045` | 70.7 / 134.1 | 70.3 / 134.5 | 39.5 / 99.2 | 1 / 0 |

Registry measurements below are ranges of the three per-seed medians on the branch. Iteration uses ns per pass, and other timings use ns per operation. At the measured sizes the flat arrays use 527 and 143 slots, respectively, at 72 bytes per slot.

| Metric | Outer node | Outer flat | Inner node | Inner flat |
| --- | ---: | ---: | ---: | ---: |
| Controlled lookup at depth 0 | 26.1–26.6 | 19.8–20.4 | 27.0–27.3 | 20.0–20.5 |
| Controlled lookup at depth 1 | 40.4–44.6 | 22.2–22.4 | 40.6–45.1 | 22.3–22.4 |
| Controlled lookup at depth 2 | 55.0–58.8 | 23.3–23.7 | 56.3–59.9 | 23.3–23.6 |
| Insert | 125.2–135.6 | 90.8–108.3 | 233.5–239.0 | 163.7–170.2 |
| Locked find and erase | 107.8–109.9 | 33.8–34.6 | 159.3–179.0 | 66.6–75.3 |
| Full iteration | 856.5–883.6 | 1214.5–1237.7 | 97.5–99.3 | 194.0–195.4 |
| Iteration with one survivor | 6.8–6.9 | 7.9 | 7.1–7.5 | 8.6–8.7 |
| Empty iteration | 6.5 | 6.9–7.0 | 6.5 | 7.1–7.3 |
| Allocated bytes per entry | 73.7 | 148.2 | 63.9 | 160.9 |

The overflow stress burst reallocates once per seed. The array grows from 1,180,728 to 1,328,256 bytes and the growth insertion takes 81.6–92.1 µs across the three seed medians. Flat insertion and erase are faster in the natural fixture, with higher memory use and slower full scans.

The ordinary flat lookup pair is 1.6–2.4 ns/op above the archived 51.5 ns/op target at the process-median level. Individual branch run medians reach 50.9 ns/op. The residual is in the timed two-map replica window. The ordinary logs report seeds but lack per-stage timings and probe depths, and the archived pre-seeding build was measured in a separate session. The fixed-seed sweep runs without store warm-up or the preceding read and write windows. Its 39.1–39.5 ns/op results establish the advantage over the node control in that harness. The record leaves the residual component unidentified and the 51.5 ns/op target open.

#### Floor division on the lookup path

In the #426 measurements below, both the ordinary 2D `lookup` rows and the fixed-seed `flat` rows timed `TimeLookupWindows` on `FlatReplicaMaps`. Both included `Geometry::ChunkToLarge`, two `std::mutex` acquisitions and releases, and two `shared_ptr` copies and releases. The ordinary run first opened a writable store, which started the writer-heartbeat threads even with background maintenance disabled. The seed sweep built only replicas. With glibc and libstdc++, entering multithreaded mode can make uncontended mutex operations and owner-count updates costlier even on an unshared replica. The timing gap compares the two replica setups. Isolating the thread-mode, code layout and cache effects requires a controlled measurement. [Writer lock and heartbeat](../../src/process_lock.cpp#L311).

The expected costs below are estimates for warm hits on the measured platform. Instructions and loads can overlap, so the estimates do not add up to a measured total.

| Step in `lookup` | Expected cost before the change |
| --- | --- |
| Read the query coordinate by reference, call `ChunkToLarge` and form the outer key | The streamed query load and call/return cost a few cycles when hot. Two runtime signed divisions for `x` and `y` plus their floor corrections take several ns, even at the origin. The 2D path validates `z` and uses zero for the outer `z`. |
| Lock, probe and pin the outer owner, then unlock | One uncontended mutex lock/unlock pair and one owner increment. Each locked read-modify-write can cost several ns on a hot cache line in a multithreaded process. The seeded hash takes a few ns with three independent finalizers, each with two multiplies and shift/XOR steps. The probe needs a dependent slot load and a stored-hash and exact-key check at home. A displaced entry requires further slot loads. |
| Lock, probe and pin the regular owner, then unlock | The same costs for the regular key. This stage depends on the outer hit for its mutex, registry storage and salts. The fixed-seed controlled home hit measured about 20 ns per registry including the hash, lock and owner copy and release. No probe rehashes a resident key or copies the query key. |
| Load the marker, accumulate it and release both owners | A dependent load of a hot word, an integer addition and two owner decrements. The corresponding owner lifetimes in the store protect against concurrent retirement and eviction. Clock reads are amortized over 1,024 operations. No per-operation callable dispatch, epoch check, allocation or I/O runs in the replica. |

The engine `read` and `write` rows also perform block-to-chunk and local-index arithmetic, with dimension and bounds checks. A resident hit adds the cache mutexes' waiter loads on unlock, the loader's retired-container check and an eviction recency update of one atomic fetch-add and one relaxed store. Each hot check is a load and branch, and the access-clock fetch-add is a shared read-modify-write. A point read then takes the payload's shared mutex and extracts packed bits. A write takes the exclusive payload lock and performs validation, version, commit-time and WAL batch work. The warm writable hit invokes no `std::function` load callback. Read-only refresh and no-cache eviction epoch checks are outside these point-benchmark hits. [Point operations](../../src/block_ops.cpp), [cache admission and recency](../../src/chunk_cache.cpp), [no-cache read protocol](../../src/world_read.cpp).

#### Measured read regression and lookup changes

Both comparisons used eight alternating process pairs, 15 runs per process, one pinned CPU, Release GCC 15.2 on Linux and a Ryzen 5 4600H. All ran the default 16,384-chunk fixture with 204,800 operations per window. Each build column is the median of the eight `median_ns_per_op` values from that metric and side's `summary` rows. Each paired column is the median of the eight per-pair differences.

| Window (ns/op) | Main `a298ced2` (division comparison) | Division branch `b1bef5f4` | Division branch minus main | Pre-seeding `ddf7673` | Main `a298ced2` (pre-seeding comparison) | Main minus pre-seeding |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Lookup one | 53.40 | 54.50 | +0.70 | 51.60 | 53.45 | +1.85 |
| Lookup many | 174.90 | 170.60 | -4.05 | 262.45 | 173.55 | -89.50 |
| Read one | 171.85 | 180.60 | +8.20 | 135.70 | 176.30 | +41.00 |
| Read many | 501.20 | 497.15 | -6.35 | 555.95 | 500.75 | -54.05 |
| Write one | 1927.20 | 1919.75 | -5.05 | 1910.80 | 1936.05 | +22.80 |
| Write many | 2502.65 | 2503.30 | +1.30 | 2661.05 | 2514.35 | -143.55 |

The comparison from `ddf7673` to `a298ced2` shows a paired 41.00 ns/op one-chunk read increase and a 1.85 ns/op lookup increase. The read and lookup rows time different code. Their difference motivates tracing the engine hit and supplies no per-stage timing. The division branch combines the geometry specialization and benchmark changes. Its one-chunk results led to dropping the specialization, with its individual effect still unmeasured.

| Engine step on a warm writable hit | Source change since `ddf7673` and expected cost |
| --- | --- |
| Validate bit layout, compute chunk and local index, compute large coordinate | The same cached layout flag, dimension and bounds checks, floor divisions and index arithmetic. No added work at source level. |
| Lock both cache registries and probe | The native mutex pairs remain. The deadline/stop-capable `LockCache` adds two helper calls and predictable fast-path checks. Unlock adds two waiter loads and normally skips notification. Allow several hot-cache ns for these additions. The seeded finalizers take a few ns per key, while the flat home-slot probes avoid node traversal and bucket modulus. The replica measures the combined registry and hash effect under its own locks and layout. |
| Pin owners and finish cache admission | Both builds copy and release one outer owner and one regular owner. The `shared_ptr` counts still cost several ns per atomic update when hot. Main adds failure-cleanup state and a dismissal on hits, with no cleanup call on success. The retired, read-only and hit tests already existed. The access tick already used one relaxed fetch-add and one relaxed store. |
| Enter and exit the payload lock | Pre-seeding used a native shared lock on Linux. Main takes and releases an internal `std::mutex` at both entry and exit, updates the reader count, and checks for a waiting writer and for waiters to wake. It also goes through `LockStatementChunkShared` and checks the thread-local statement context. Expect an extra low-tens-of-ns synchronization cost on hot uncontended hits, plus a few cycles of control work. With no active statement, the check reads no clock and takes no control mutex. |
| Check presence and extract bits | The same presence test and `BitCodec::ExtractBits`, with a 15-character result that fits the measured library's inline string buffer. Feed producer registration and version reservation belong to writes. Image or WAL decoding, version recovery and generation refresh are outside this warm writable hit. |

#426 replaced the plain payload-lock fast path with an acquire CAS and a release atomic decrement. Explicit deadline and stop-aware acquisitions enter the wait routine, with sleeping and waking serialized by its wait mutex. The state word includes waiting-writer priority and the existing MinGW single-reader restriction. The change applies to the engine `read` and `write` windows. The `lookup` replica has no payload lock. [Payload lock](../../include/chunkdb/chunk_store.hpp#L67), [wait and cancellation](../../src/statement_control.cpp#L218).

Both the store and replica use the same inner and outer coordinate hashers. They now compute the rotated contribution for `z = 0` when deriving the salts. Each zero-depth hash loads that value and skips one finalizer and rotation. A two-stage 2D lookup skips four integer multiplies plus their shifts and XORs. The conditional selects the full mix for nonzero `z`. Both routes produce the original seeded hash bits, including the fold on 32-bit builds, so bucket placement and exact key comparisons remain the same. [Coordinate hashers](../../include/chunkdb/types.hpp#L50).

For the #426 comparison, build separate Release binaries with matching options and the same benchmark source. The isolated baseline was `eef2f42c` and the merge target was the current-main baseline. In either case the scratch baseline checkout used the two benchmark files from #426. `MAIN_BIN` and `BRANCH_BIN` are the directories containing the resulting binaries.

```sh
cp "$BRANCH_SRC/bench/chunk_map_bench.cpp" "$BRANCH_SRC/bench/chunk_map_bench_args.hpp" "$MAIN_SRC/bench/"
```

Run at least 15 fresh process pairs on the same pinned CPU and data filesystem, alternating which build runs first. Compare the one-chunk `lookup` median against 51.5 ns/op and compare `read one` and all three `many` medians against the paired baseline. Measured at 33538acb against main a298ced2 (AMD Ryzen 5 4600H, Linux, GCC 15.2, Release, 8 alternating process pairs pinned to one CPU, 15 runs each, median of the per-process medians in ns/op): lookup one 52.3 against 53.1, lookup many 175.8 against 174.5, read one 167.0 against 171.2, read many 406.8 against 505.3, write one 1,920 against 1,935, write many 2,489 against 2,514. One-chunk lookup stays above the 51.5 ns/op target and read one above the pre-seeding 135.6 ns/op, so the #324 cost box stays open.

```sh
taskset -c "$CPU" "$MAIN_BIN/chunkdb_chunk_map_bench" --chunks 16384 --ops 204800 --runs 15 --data-dir "$BENCH_DIR"
taskset -c "$CPU" "$BRANCH_BIN/chunkdb_chunk_map_bench" --chunks 16384 --ops 204800 --runs 15 --data-dir "$BENCH_DIR"
```

The opt-in `--mixed-3d` profile uses 8 × 3 × 4 large chunks and 16 × 16 × 1 regular chunks. It keeps every query at `z = -5` and repeats chunk `(9,-4,-5)` inside large chunk `(1,-2,-2)` on `side=one`. After setup it reads the engine chunk directly by its chunk coordinate and checks that every block is present. The engine windows call the 3D point APIs, warm both operation sequences before timing, and check the values written and the warm-cache counters. Use the same pairing procedure and compare `lookup`, `read` and `write` medians on both sides to check the nonzero-depth path.

```sh
taskset -c "$CPU" "$MAIN_BIN/chunkdb_chunk_map_bench" --mixed-3d --chunks 256 --ops 204800 --runs 15 --data-dir "$BENCH_DIR"
taskset -c "$CPU" "$BRANCH_BIN/chunkdb_chunk_map_bench" --mixed-3d --chunks 256 --ops 204800 --runs 15 --data-dir "$BENCH_DIR"
```

#### Warm point reads after #426

The 167.0 ns/op read includes #426's atomic payload lock. At `a298ced2`, an uncontended read took the internal mutex at entry and exit. The 52.3 ns/op lookup is the two-registry replica, and the two medians cover different work. The read path uses `GetBlockBits`, then checks the returned string against the expected value inside the benchmark window. [Read window](../../bench/chunk_map_bench.cpp), [point operations](../../src/block_ops.cpp).

| Step | Source-level cost and change |
| --- | --- |
| Validate and resolve the block address | The bit-layout check runs first. #426 obtains the chunk and local address in separate calls, repeating division over the same coordinates, and validates the local address again when computing its linear index. `BlockToChunkAndIndex` obtains the quotient and remainder together per axis and uses the local positions, which are within bounds by construction. |
| Convert to the large coordinate, probe both registries and pin the result | Two large-coordinate divisions in 2D, two seeded hash and slot probes, and two cache mutex acquisitions and releases. The writable point-read hit now tries the container mutex under the registry mutex and pins only the regular chunk. The registry keeps the container alive through the native unlock and waiter check. Any required notification uses the store's wait channel after releasing the registry. Cold and contended reads can repeat the probe in the ordinary loader after the locks are released. Read-only stores use the loader for generation refresh. |
| Update eviction recency | One relaxed fetch-add on the shared access clock and one relaxed store on the pinned chunk. Eviction checks regular owners before removal and still sees the point read's pin. |
| Acquire and release shared payload access | One successful acquire CAS and one release fetch-sub on an uncontended read. The read checks the thread-local pointer after acquisition and calls `StatementControl::Check` only when a statement is active. Contention enters the same stop-aware wait routine as before. The lock state and platform reader limit come from the same `RegularChunkMutex`. |
| Check presence and return 15 bits | A presence-bitmap test, bounds checking and the bit-string result. Bit extraction now looks up one eight-character group and one tail for a 15-bit result, combining adjacent bytes when the start is unaligned. The measured library holds the result inline. |

Run the six-window command with each build's own benchmark source. Run eight fresh pinned pairs, alternating which build runs first. Compare the per-process medians and the paired differences for all six windows. The absolute goals are 51.5 ns/op for lookup one and 136 ns/op for read one. Compare the many-side windows and both write windows with post-#426 main for regressions. The ordinary flat replica follows the point read's one-owner handoff. The `flat_lookup_pinned` control retains the previous two-owner path. Every `--lookup-seed` layout uses that two-owner path for warm-up and timing. The sweep reports `lookup_owners=pinned`.

```sh
taskset -c "$CPU" "$MAIN_BIN/chunkdb_chunk_map_bench" --chunks 16384 --ops 204800 --runs 15 --data-dir "$BENCH_DIR"
taskset -c "$CPU" "$BRANCH_BIN/chunkdb_chunk_map_bench" --chunks 16384 --ops 204800 --runs 15 --data-dir "$BENCH_DIR"
```

Run the breakdown separately with a common recorded replica seed. Compare `point_address_split` with `point_address_combined` and `flat_lookup_pinned` with `flat_lookup_handoff` within the branch. For payload admission, compare `statement_lock_no_statement` with `point_read_lock_no_statement`, then compare `statement_lock_active_statement` with `point_read_lock_active_statement`. Both pairs run in the branch, using the existing statement-aware wrapper and the point-read helper on the same resident chunk's shared lock and presence bitmap. The active controls run under a started statement with no deadline. Setup and the owner pin are outside the timed loops. The benchmark alternates the order within each pair.

`packed_bit_read` times extraction from the populated chunk's copied payload. These stage windows measure individual work in their own loops. Use the engine's `read` row for end-to-end acceptance. The breakdown seed selects replica placement and the engine continues to choose its seed from the OS.

```sh
taskset -c "$CPU" "$MAIN_BIN/chunkdb_chunk_map_bench" --chunks 16384 --ops 204800 --runs 15 --data-dir "$BENCH_DIR" --lookup-breakdown --replica-hash-seed "$REPLICA_HASH_SEED"
taskset -c "$CPU" "$BRANCH_BIN/chunkdb_chunk_map_bench" --chunks 16384 --ops 204800 --runs 15 --data-dir "$BENCH_DIR" --lookup-breakdown --replica-hash-seed "$REPLICA_HASH_SEED"
```

#### Paired point-read and write results

The paired benchmark compared main `35239ab0` with `8216a8c0` in eight alternating process pairs, Release GCC 15.2 on Linux, pinned to one CPU, with failpoints enabled. Each side used its own benchmark. The entries are medians of the per-process medians in ns/op.

| Window | Main | #442 at `8216a8c0` |
| --- | ---: | ---: |
| Lookup one | 52.2 | 45.5 |
| Lookup many | 169.3 | 165.4 |
| Read one | 163.5 | 93.5 |
| Read many | 404.7 | 349.5 |
| Write one | 1,898.1 | 1,970.6 |
| Write many | 2,467.9 | 2,484.9 |

The timed write calls `SetBlockBits` and uses the ordinary two-owner loader, exclusive payload guard and packed-bit writer. The point-read cache handoff, shared payload guard and `ExtractBits` are outside that call path. The two measured revisions forked from `437d0b76`. Main includes intervening changes such as #433's WAL statistics members. The additional wake-test pointer in #442 also displaced the cache registry and mutex in the failpoints-enabled store layout. The paired timings leave the contribution of those layout changes unresolved. [Write window](../../bench/chunk_map_bench.cpp), [point writes](../../src/block_ops.cpp), [cache locks](../../include/chunkdb/chunk_store.hpp).

The follow-up consolidates cache test events into one pointer and reuses the combined coordinate calculation in the two bit-write entry points. The packed-bit writer checks the destination range and updates each partial byte with one masked store. Plain SET validates the digits before cache admission and carries that result into packing. The loader, exclusive payload guard, WAL append and commit sequence continue to apply. A test holds a populated container across the read's try-lock and verifies the fallback returns the same resident chunk while another container stays available.

Repeat the same six-window command with a main baseline and the revised branch based on that same main revision. A matched-base comparison against the earlier #442 code can isolate the effect of the follow-up. Check the read and lookup targets and compare both write windows and every many-side window against main. The table records the earlier #442 run.
