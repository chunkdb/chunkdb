# Resident chunk memory in sparse writes

The first repeat at `0645b43` measured 1,380 B in relaxed and 2,390 B in fsync-wal per warm chunk. The 1,010 B difference is current process RSS growth divided by 16,384 loaded chunks. It includes allocator retention and store startup. The fsync-wal row is above the 2 KiB target in #25. Live heap growth for that run is still unknown. [2026-11-08 Linux/ext4 record](../releases/PERFORMANCE_HISTORY.md#recorded-for-the-20-engine-2026-11-08-linuxext4)

## What the benchmark does

The benchmark takes its baseline before opening a fresh store and samples again after one changed `SetBlockBits` per chunk, before launching the workers that write the next 5,000 chunks. Warm-up runs on the caller thread and fills the cache without eviction. Each chunk gets two changed payload bytes and one changed presence byte. One frame per chunk is below both checkpoint thresholds and below the relaxed group-commit threshold of eight. Current source is [configuration and warm-up](../../bench/large_world_bench.cpp#L465) and [ordinary mutation commit](../../src/block_ops.cpp#L184). In the measured revision, see `0645b43:bench/large_world_bench.cpp:402,454–491` and `0645b43:src/block_ops.cpp:137–148`. That revision kept each store alive after the repeat unless `--close-store` was set. The current benchmark closes the store after sampling.

Both modes take the cache map, large-chunk, live-instance registry and chunk locks for these cold writes. Both build the image and WAL names and probe the fresh storage, admit the same chunk object and cache entries, and allocate the 512 B payload and 32 B presence buffers. The write retains a two-byte before-image scratch buffer per chunk and uses thread-local after-image scratch. Both modes grow a per-chunk WAL vector for the same two-span frame. A successful fsync-wal flush calls `clear()` and retains the vector's capacity, while relaxed retains the frame in the same capacity. The current `cache_charge_before_bytes` estimate uses the charge computed at admission, before those writes, and excludes dynamic filesystem paths and stdio streams. See [cache admission](../../src/chunk_cache.cpp#L271), [cache charge](../../src/chunk_cache.cpp#L167), [bit write](../../src/block_ops.cpp#L306), and [flush completion](../../src/wal_writer.cpp#L637). The corresponding measured paths are `0645b43:src/chunk_cache.cpp:123–232,300–310,456–486`, `0645b43:src/block_ops.cpp:230–294`, and `0645b43:src/wal_writer.cpp:519–522`.

## Where the modes differ

1. **A stored WAL path for each chunk that flushes.** fsync-wal builds and assigns `chunk->wal_path` when it first opens the WAL. Closing a stream on pool replacement releases the stream while keeping the chunk and its path. At the warm boundary this gives one populated path per fsync-wal chunk and zero in relaxed. A path owns native string storage and may also allocate storage for its components. The first open in each large-chunk directory also retains one parent-directory cache key. These costs are visible as live allocations from the path builder and directory cache. A pool-cap change should move the stream allocation stacks while leaving the path stacks close to the same total. See [stream open](../../src/wal_stream_pool.cpp#L400), [stream close](../../src/wal_stream_pool.cpp#L486), and [parent cache](../../src/wal_stream_pool.cpp#L295). At the measured revision, see `0645b43:src/wal_stream_pool.cpp:219–266,275–305,424–444`.
2. **Open stream storage and pool entries.** Each open WAL has a `WalAppendStream`, a POSIX `FILE` and its stdio write buffer, and a pool map node and LRU node. The default cap is 1,024, subject to the descriptor reserve, and each new open after saturation closes a previous stream. The fsync-wal warm-up should reach the effective cap, while relaxed should report zero. The default cap covers one stream for every 16 resident chunks in the recorded workload. To account for the entire RSS gap this component would have to contribute 16,160 B per open stream. With a cap of one, a run that reached 1,024 should have 1,023 fewer live streams and corresponding pool entries. Compare the reported counts and the live bytes rooted at `fdopen`, `fwrite` and pool reservation. The recorded implementation used the same POSIX stdio and bounded pool in `0645b43:src/wal_stream_pool.cpp:159–215,328–342,521–585`. [POSIX stream I/O](../../src/wal_stream_pool.cpp#L195), [pool reservation](../../src/wal_stream_pool.cpp#L582), [descriptor cap](../../src/store_resources.cpp#L45)
3. **Allocation churn and RSS outside the live heap.** On the observed Linux path each first flush opens the WAL, writes and flushes a header and a frame, opens the file again for `fdatasync` and opens its parent for `fsync`, then closes the two sync descriptors. Preparing the first WAL in a directory also does filesystem work to establish the directory's durability. Sibling cold loads in fsync-wal encounter that directory after the first write creates it. The stream pool takes a parent-cache mutex and a pool mutex, reads the steady clock on reservation, and takes the previous chunk's lock to retire its stream once full. Path assembly, parent lookup and WAL header encoding allocate transient storage. Replaced stream allocations are also freed during warm-up and can leave resident allocator pages. On current main each file or directory sync on this path checks native identity with `fstat` and registers a stack entry under the durability-state mutex on entry and exit. This is additional work relative to the recorded revision. Successful POSIX sync closes now defer building the diagnostic string until an error. On the recorded libstdc++ build this removes one temporary heap allocation per synced file close and one per synced directory close, including two per fresh fsync-wal WAL plus the closes from first directory preparation. All those labels were already dead at the warm-up sample. Compare cumulative allocation counts before and after for those call stacks, then compare live bytes and unprofiled RSS separately. See [flush and sync](../../src/wal_writer.cpp#L524), [POSIX sync](../../src/durability_io.cpp#L785), [registration](../../src/durability_io.cpp#L179), and [close](../../src/durability_io.cpp#L542). For the recorded revision see `0645b43:src/wal_writer.cpp:412–482` and `0645b43:src/durability_io.cpp:386–425,593–649`.

The fsync-wal success path bypasses the unsynced file and directory tracking used by a relaxed flush. Relaxed never reaches that tracking during this warm-up. The measured revision's snapshot generation guard touched a store-wide mapped counter, with bookkeeping reused by the writer thread. Current main also writes to a bounded mapped coordinate ring on each flush. This can add file-backed RSS to the current fsync-wal run. Ordinary kernel cache for WAL files written through stdio is separate from process RSS. See [the flush branch](../../src/wal_writer.cpp#L556) and [the current mapped ring](../../src/snapshot_generation.cpp#L337), compared with `0645b43:src/snapshot_generation.cpp:274–305,684–717`.

## Reproduce and attribute

Use a symbolized Release build with failpoints off and an existing writable directory on the ext4 device. Run each command in its own process. For a before/after comparison at the current base, build the benchmark probes from this change in both builds and keep the storage sources at their respective revisions. Use the same data-directory parent and descriptor limit, since stored path length and the effective stream cap affect the results. For direct attribution of the original row, add the same probes at the baseline and warm-up sample points in `0645b43`. Use a private disposable data directory for that revision.

```bash
bench=./build-bench/chunkdb_large_world_bench
args=(--scenario sparse-writes --cache 16384 --chunks 5000 --threads 1 \
      --repeats 1 --output csv --data-dir "$EXT4_PARENT")

"$bench" "${args[@]}" --durability relaxed
"$bench" "${args[@]}" --durability fsync-wal
"$bench" "${args[@]}" --durability fsync-wal --max-open-wal-streams 1
```

Compare `loaded_after_warmup`, `wal_streams_after_warmup` and `rss_bytes_per_warm_chunk`. For the original five-repeat command use `--repeats 5` and compare only row 1. Keep a separate set of CSV rows without allocator instrumentation for RSS.

On Linux, set `TCMALLOC` to the path to gperftools' full `libtcmalloc.so` and use an empty, writable profile directory. The heap samples bracket store construction and warm-up. The benchmark labels the two dumps in the profiler log. The raised interval thresholds keep automatic interval dumps outside this workload.

```bash
profiles=$(mktemp -d)
profile() {
    local label=$1
    shift
    LD_PRELOAD="$TCMALLOC" HEAPPROFILE="$profiles/$label" \
      HEAP_PROFILE_ALLOCATION_INTERVAL=1073741824 HEAP_PROFILE_INUSE_INTERVAL=1073741824 \
      HEAP_PROFILE_TIME_INTERVAL=0 \
      "$bench" "${args[@]}" --profile-warmup "$@" \
      >"$profiles/$label.csv" 2>"$profiles/$label.log"
}
profile relaxed --durability relaxed
profile fsync-wal --durability fsync-wal
profile fsync-wal-cap1 --durability fsync-wal --max-open-wal-streams 1

for label in relaxed fsync-wal fsync-wal-cap1; do
    base="$profiles/$label.0001.heap"
    warm="$profiles/$label.0002.heap"
    head -n 1 "$base" "$warm"
    google-pprof --text --inuse_space --base="$base" "$bench" "$warm"
    google-pprof --text --alloc_objects --base="$base" "$bench" "$warm"
done
```

Subtract the baseline live byte total in the raw profile header from the warm total and divide by `loaded_after_warmup` for each mode. Use the live-space stacks to account for path and stream storage. Cap sensitivity in live stream stacks identifies the pooled share. A remaining live difference at cap one with path-builder stacks points to retained paths. A live-byte gap that explains most of the profiled run's RSS gap leaves little room for allocator retention; a small live gap together with high allocation churn supports that candidate. The allocator used for profiling changes RSS behavior. Keep its CSV rows with the profiles and record the stock allocator's RSS separately.

Compare the same command, mode and cap across the before and after builds. The POSIX close change should remove the transient close-label stacks while preserving sync counts and live cache contents. Record both modes' first-repeat RSS and live bytes per warm chunk, with the commit, allocator, profiler, host and filesystem. The remaining part of #325 is to measure how much each source contributes to the gap and check the live and RSS results against the capacity target.
