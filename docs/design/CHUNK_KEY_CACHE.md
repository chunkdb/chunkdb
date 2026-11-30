# Coordinate hashing and large-chunk admission

Both coordinate hashers use the same nonlinear mixing function over all three signed axes, including a zero third axis.
A process seed is obtained once from the existing operating-system random source. Three distinct axis salts are derived once from that seed and copied into each default-constructed hash functor.
Seed initialization failure propagates before a map can use its hasher; there is no predictable fallback seed or random work during lookup.
Both hashers accept an explicit seed and derive its salts at construction for fixed-input distribution and collision-family checks.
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
2. **Mandatory mixing contributes a fixed cost even at the head of both buckets.** On a4417503, each hash had three serial finalizer calls, including for a zero third axis, with two multiplications and three shift/XOR steps per call. The two query hashes alone total 12 source-level multiplications per hit. The mixer uses the same operations for every seed.
3. **Comparison paths and placement can contribute at equal depth.** A predecessor whose `x` differs from the target fails immediately. With matching `x`, equality examines `y` and, when it matches too, `z`. Bucket and node addresses can also change cache-line reuse and conflicts. OS scheduling and process layout can move all stages together. [Coordinate equality](../../include/chunkdb/types.hpp#L13).

Run the following in at least three fresh processes, with `EXT4_BENCH_DIR` set to the benchmark's ext4 parent. Use the same Release compiler, lock mode and failpoint setting across comparisons. Both historical output files report `failpoints=on`.

```sh
taskset -c 2 ./build/chunkdb_chunk_map_bench --chunks 16384 --ops 204800 --runs 15 --data-dir "$EXT4_BENCH_DIR" --lookup-breakdown
```

- For depth, use the seeded `layout=full` rows. Compare `large_lookup` and `regular_lookup` with each map's `predecessors` across seeds, then check whether the combined one-side lookup follows. `occupants` counts the whole bucket. `keys` lists the predecessors in map iteration order, which follows the lookup chain on libstdc++. The full legacy rows expose the old hash's depth in the same fixture.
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

#### Lookup path and candidate

Both hashers use one `find` for each map. Each query hash is calculated under that map's lock and must finish before the bucket array is indexed. At the first node libstdc++ compares the exact same three signed coordinates for both hashers. Both map types use a runtime bucket-count modulo and the same successor check after a rejected key. Legacy's origin hash is zero and the seeded origin generally uses all 64 hash bits, so the same modulo may still cost differently. There is no explicit prefetch on either path. Both hash operators are defined in the header and can be inlined. On a4417503, the seeded lookup reads the seed stored in the functor at construction. [Replica lookups](../../bench/chunk_map_bench.cpp), [coordinate hashers](../../include/chunkdb/types.hpp), [store lookups](../../src/chunk_cache.cpp).

The source-level dependency is three serial finalizers per query hash feeding the bucket reduction and pointer loads, twice per lookup pair. The isolated loop can overlap work from different iterations and reports throughput. It cannot bound the dependent latency on a hit. The candidate keeps the three finalizers and mixes the axes in parallel using three distinct seed-derived salts, then rotates and XORs the results. It shortens the arithmetic dependency to one finalizer plus the combine. It adds two salt words per hasher and their loads, with no new request-path locks, allocations, syscalls or clock reads. The existing collision-family tests still apply, and signed diagonals and axis swaps exercise symmetry in the new combine.

On the Linux Ryzen 5 4600H, GCC 15.2 Release fixture above, expect roughly **60–65 ns/op** for a one-chunk lookup pair at zero predecessors with the candidate. This is a source-based estimate from the 72.5–72.8 ns/op head medians in the four matched-depth pairs and the ~21 ns/op live gap. Two of the three serial finalizers per query leave the dependency chain, with residual cost for one finalizer, combining, salt loads and possible modulo latency. Populated maps can add traversal, and the new hash changes bucket placement. The historical 51.5 ns/op remains the target for the six-window command.

The opt-in query-hash mode runs the following command for each seed. `hash=previous` uses the a4417503 seeded mixer, `hash=seeded` uses the candidate, and `hash=legacy` uses the pre-seeding XOR. The previous control can replay the recorded seeds after the production hash changes.

```sh
taskset -c 2 ./build/chunkdb_chunk_map_bench --chunks 16384 --ops 204800 --runs 15 --data-dir "$EXT4_BENCH_DIR" --lookup-breakdown --lookup-query-hash --replica-hash-seed "$REPLICA_HASH_SEED"
```

Within a hasher and layout, both modes use the same `unordered_map` instances and entries through heterogeneous `find`. The live query calls the normal hasher, and the precomputed query reads the same full hash from a volatile slot filled before timing. The hashers still compute stored-node hashes on demand on libstdc++. Both modes use hash reduction, coordinate equality, geometry conversion in the combined stage, the same locks and the same owner copying. The hasher order rotates each run and the first mode alternates. Check the schedule in `query_hash_order` and the depths and ordered predecessors in `query_bucket`. Start with `layout=head` for matched depths. For each stage, `hash=previous-minus-legacy` and `hash=seeded-minus-legacy` report live and precomputed gaps. The `query_hash=paired-saving` rows report the median, minimum and maximum of live gap minus precomputed gap calculated within each run. The precomputed gap can include modulo latency, differing bucket placement or benchmark overhead.

#### Next measurement

Run the query-hash comparison and repeat the original six windows against a matched current-main build and the historical baseline. Check both coordinate types against the #134 collision families. The six-window measurements will show how much of the estimated one-chunk recovery materializes and whether the many-chunk gain holds.

For an isolated traversal measurement, time the deep populated replica before and after relinking the target node to the front of the large-map bucket outside the timed window. Compare the ordered bucket chains and preserve the bucket index, occupants, node addresses and regular-map path. A second matched deep seed, a populated seed with both targets at the head, and more unforced seeds would show how well the current estimate generalizes. Cache-miss counts can test any placement difference that repeats in a larger sample.
