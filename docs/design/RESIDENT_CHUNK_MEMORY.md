# Resident chunk memory in sparse writes

The first repeat at `0645b43` measured 1,380 B in relaxed and 2,390 B in fsync-wal per warm chunk. The 1,010 B difference is current process RSS growth divided by 16,384 loaded chunks. It includes allocator retention and store startup. The fsync-wal row is above the 2 KiB target in #25. Live heap growth for that run is still unknown. [2026-11-08 Linux/ext4 record](../releases/PERFORMANCE_HISTORY.md#recorded-for-the-20-engine-2026-11-08-linuxext4)

## What the benchmark does

The benchmark takes its baseline before opening a fresh store and samples again after one changed `SetBlockBits` per chunk, before launching the workers that write the next 5,000 chunks. Warm-up runs on the caller thread and fills the cache without eviction. Each chunk gets two changed payload bytes and one changed presence byte. One frame per chunk is below both checkpoint thresholds and below the relaxed group-commit threshold of eight. In the measured revision, see `0645b43:bench/large_world_bench.cpp:402,454–491` and `0645b43:src/block_ops.cpp:137–148`. That revision kept each store alive after the repeat unless `--close-store` was set. The current benchmark closes the store after sampling. [Configuration](../../bench/large_world_bench.cpp#L540), [warm-up](../../bench/large_world_bench.cpp#L653), [ordinary mutation commit](../../src/block_ops.cpp#L184)

Both modes take the cache map, large-chunk, live-instance registry and chunk locks for these cold writes. Both build the image and WAL names and probe the fresh storage, admit the same chunk object and cache entries, and allocate the 512 B payload and 32 B presence buffers. The write retains a two-byte before-image scratch buffer per chunk and uses thread-local after-image scratch. Both modes grow a per-chunk WAL vector for the same two-span frame. A successful fsync-wal flush calls `clear()` and retains the vector's capacity, while relaxed retains the frame in the same capacity. The current `cache_charge_before_bytes` estimate uses the charge computed at admission, before those writes, and excludes dynamic filesystem paths and stdio streams. See [cache admission](../../src/chunk_cache.cpp#L271), [cache charge](../../src/chunk_cache.cpp#L167), [bit write](../../src/block_ops.cpp#L306), and [flush completion](../../src/wal_writer.cpp#L637). The corresponding measured paths are `0645b43:src/chunk_cache.cpp:123–232,300–310,456–486`, `0645b43:src/block_ops.cpp:230–294`, and `0645b43:src/wal_writer.cpp:519–522`.

## Where the modes differ

1. **A stored WAL path for each chunk that flushes.** fsync-wal builds and assigns `chunk->wal_path` when it first opens the WAL. Closing a stream on pool replacement releases the stream while keeping the chunk and its path. At the warm boundary this gives one populated path per fsync-wal chunk and zero in relaxed. A path owns native string storage and may also allocate storage for its components. The first open in each large-chunk directory also retains one parent-directory cache key. These costs are visible as live allocations from the path builder and directory cache. A pool-cap change should move the stream allocation stacks while leaving the path stacks close to the same total. See [stream open](../../src/wal_stream_pool.cpp#L400), [stream close](../../src/wal_stream_pool.cpp#L486), and [parent cache](../../src/wal_stream_pool.cpp#L295). At the measured revision, see `0645b43:src/wal_stream_pool.cpp:219–266,275–305,424–444`.
2. **Open stream storage and pool entries.** Each open WAL has a `WalAppendStream`, a POSIX `FILE` and its stdio write buffer, and a pool map node and LRU node. The default cap is 1,024, subject to the descriptor reserve, and each new open after saturation closes a previous stream. The fsync-wal warm-up should reach the effective cap, while relaxed should report zero. The default cap covers one stream for every 16 resident chunks in the recorded workload. To account for the entire RSS gap this component would have to contribute 16,160 B per open stream. With a cap of one, a run that reached 1,024 should have 1,023 fewer live streams and corresponding pool entries. Compare the reported counts and the live bytes rooted at `fdopen`, `fwrite` and pool reservation. The recorded implementation used the same POSIX stdio and bounded pool in `0645b43:src/wal_stream_pool.cpp:159–215,328–342,521–585`. [POSIX stream I/O](../../src/wal_stream_pool.cpp#L195), [pool reservation](../../src/wal_stream_pool.cpp#L582), [descriptor cap](../../src/store_resources.cpp#L45)
3. **Cold-load directory scans.** The recorded row-major warm-up fills 256 directories with 64 chunks each. The first fsync-wal write creates the directory and its first WAL. The next 63 cold loads in that directory each run `CleanupAtomicTmpArtifacts`, check the entry type and compare the filename against the image's temporary-file prefix. That is 16,128 directory scans (256 × 63) and 516,096 visits to existing WAL entries (256 × (1 + … + 63)). In relaxed mode the directories are absent through the sample, so the cleanup returns after the parent probe. Compare cumulative allocation objects and bytes under `CleanupAtomicTmpArtifacts` in the paired profiles. The counts establish extra work, and the effect on retained allocator pages needs a separate measurement. The recorded paths are `0645b43:src/chunk_cache.cpp:456–486` and `0645b43:src/atomic_write.cpp:86–142`. [Cold load](../../src/chunk_cache.cpp#L629), [directory scan and filename check](../../src/atomic_write.cpp#L106)
4. **WAL creation and sync churn.** On the observed Linux path each first flush opens the WAL, writes and flushes a header and a frame, opens the file again for `fdatasync` and opens its parent for `fsync`, then closes the two sync descriptors. Preparing the first WAL in a directory also does filesystem work to establish the directory's durability. The stream pool takes a parent-cache mutex and a pool mutex, reads the steady clock on reservation, and takes the previous chunk's lock to retire its stream once full. Path assembly, parent lookup and WAL header encoding allocate transient storage. Replaced stream allocations are also freed during warm-up and can leave resident allocator pages. On current main each file or directory sync on this path checks native identity with `fstat` and registers a stack entry under the durability-state mutex on entry and exit. This is additional work relative to the recorded revision. Successful POSIX sync closes now defer building the diagnostic string until an error. On the recorded libstdc++ build this removes one temporary heap allocation per synced file close and one per synced directory close, including two per fresh fsync-wal WAL plus the closes from first directory preparation. All those labels were already dead at the warm-up sample. Compare cumulative allocation counts before and after for those call stacks. The recorded paths are `0645b43:src/wal_writer.cpp:412–482` and `0645b43:src/durability_io.cpp:386–425,593–649`. [Flush and sync](../../src/wal_writer.cpp#L524), [POSIX sync](../../src/durability_io.cpp#L785), [registration](../../src/durability_io.cpp#L179), [close](../../src/durability_io.cpp#L542)

The fsync-wal success path bypasses the unsynced file and directory tracking used by a relaxed flush. Relaxed never reaches that tracking during this warm-up. The measured revision's snapshot generation guard touched a store-wide mapped counter, with bookkeeping reused by the writer thread. Current main also writes to a bounded mapped coordinate ring on each flush. This can add file-backed RSS to the current fsync-wal run. Ordinary kernel cache for WAL files written through stdio is separate from process RSS. See [the flush branch](../../src/wal_writer.cpp#L556) and [the current mapped ring](../../src/snapshot_generation.cpp#L337), compared with `0645b43:src/snapshot_generation.cpp:274–305,684–717`.

## Reproduce and attribute

Use a symbolized Release build with frame pointers, failpoints off, and an existing writable directory on the ext4 device. Each invocation starts a separate process. For a before/after comparison at the current base, build the same benchmark source and logging sink in both builds while keeping the storage sources at their respective revisions. Use the same data-directory parent and soft descriptor limit, since stored path length and the effective stream cap affect the results. The recorded run used 65,536 descriptors. For direct attribution of the original row, add the same probes at the baseline and warm-up sample points in `0645b43`. Use a private disposable data directory for that revision.

Collect writer system statistics in a separate invocation. The warm-up sampler used by `--system-stats` contributes to process memory before the warm heap and RSS samples.

```bash
bench=./build-bench/chunkdb_large_world_bench
args=(--scenario sparse-writes --cache 16384 --chunks 5000 --threads 1 \
      --repeats 1 --output csv --warmup-memory-details --data-dir "$EXT4_PARENT")

results=$(mktemp -d)
ulimit -S -n >"$results/nofile-soft.txt"
stock() {
    local label=$1
    shift
    env -u LD_PRELOAD -u HEAPPROFILE -u HEAPPROFILESIGNAL "$bench" "${args[@]}" "$@" \
      >"$results/$label.csv" 2>"$results/$label.log"
}
stock stock-relaxed --durability relaxed
stock stock-fsync-wal --durability fsync-wal
stock stock-fsync-wal-cap1 --durability fsync-wal --max-open-wal-streams 1
stock trim-relaxed --durability relaxed --trim-warmup
stock trim-fsync-wal --durability fsync-wal --trim-warmup
```

Compare `loaded_after_warmup`, `wal_streams_after_warmup` and `rss_bytes_per_warm_chunk` in the stock CSVs. For the original five-repeat command use `--repeats 5` and compare only row 1. In the corresponding stderr logs subtract the baseline from the warm sample for Linux's approximate `RssAnon`, `RssFile` and `RssShmem` counters separately. The file-backed delta includes process mappings such as the snapshot records. In the glibc trim runs, `released=1` reports that glibc returned memory. Compare warm minus post-trim anonymous RSS with the store still open to estimate the size of that release. A small drop leaves open retention in fragmented pages or allocator caches. Use the untrimmed runs for benchmark timing. [Linux RSS fields](https://man7.org/linux/man-pages/man5/proc_pid_status.5.html), [glibc trim](https://man7.org/linux/man-pages/man3/malloc_trim.3.html)

Set `TCMALLOC` to the path to gperftools' full `libtcmalloc.so`. First run with the allocator preloaded and profiling disabled. Then collect heap profiles with the same allocator and arguments. The benchmark saves the requested snapshots using their run and phase labels so automatically numbered gperftools dumps cannot be substituted.

```bash
preloaded() {
    local label=$1
    shift
    env -u HEAPPROFILE -u HEAPPROFILESIGNAL LD_PRELOAD="$TCMALLOC" "$bench" "${args[@]}" "$@" \
      >"$results/$label.csv" 2>"$results/$label.log"
}
profile() {
    local label=$1
    shift
    env -u HEAPPROFILESIGNAL LD_PRELOAD="$TCMALLOC" HEAPPROFILE="$results/$label" \
      HEAP_PROFILE_ALLOCATION_INTERVAL=1073741824 HEAP_PROFILE_INUSE_INTERVAL=1073741824 \
      HEAP_PROFILE_DEALLOCATION_INTERVAL=0 HEAP_PROFILE_TIME_INTERVAL=0 \
      "$bench" "${args[@]}" --profile-warmup "$@" \
      >"$results/$label.csv" 2>"$results/$label.log" || return 1
    local phase file header
    for phase in baseline warm; do
        file="$results/$label.run-1.$phase.heap"
        if ! [[ -r "$file" ]] || ! IFS= read -r header <"$file" || [[ "$header" != "heap profile: "* ]]; then
            printf 'Missing or unreadable %s profile: %s\n' "$phase" "$file" >&2
            return 1
        fi
    done
}
preloaded tcmalloc-relaxed --durability relaxed || exit 1
preloaded tcmalloc-fsync-wal --durability fsync-wal || exit 1
preloaded tcmalloc-fsync-wal-cap1 --durability fsync-wal --max-open-wal-streams 1 || exit 1
profile relaxed --durability relaxed || exit 1
profile fsync-wal --durability fsync-wal || exit 1
profile fsync-wal-cap1 --durability fsync-wal --max-open-wal-streams 1 || exit 1

for label in relaxed fsync-wal fsync-wal-cap1; do
    base="$results/$label.run-1.baseline.heap"
    warm="$results/$label.run-1.warm.heap"
    head -n 1 "$base" "$warm"
    google-pprof --text --inuse_space --base="$base" "$bench" "$warm"
    google-pprof --text --alloc_objects --base="$base" "$bench" "$warm"
    google-pprof --text --alloc_objects --focus=CleanupAtomicTmpArtifacts --base="$base" "$bench" "$warm"
    google-pprof --text --alloc_space --focus=CleanupAtomicTmpArtifacts --base="$base" "$bench" "$warm"
done
```

Subtract the baseline live byte total in the raw profile header from the warm total and divide by `loaded_after_warmup` for each mode. Use the live-space stacks to account for path and stream storage. Cap sensitivity in live stream stacks identifies the pooled share. A remaining live difference at cap one with path-builder stacks points to retained paths. Compare the cumulative allocation reports for `CleanupAtomicTmpArtifacts` to quantify the extra cold-load churn.

Compare anonymous and file-backed RSS growth in the profiled and unprofiled tcmalloc runs to see the effect of enabling profiling. The profiler's own arena and allocation tables can contribute to RSS outside the reported live heap, including allocations made while saving the baseline. Use the stock RSS breakdown and trim runs for the file-backed and releasable allocator contributions. [gperftools profiler arena](https://github.com/gperftools/gperftools/blob/master/src/heap-profiler.cc#L107-L149), [gperftools allocation tables](https://github.com/gperftools/gperftools/blob/master/src/heap-profile-table.cc#L75-L89)

Compare the same command, mode and cap across the before and after builds. The POSIX close change should remove the transient close-label stacks while preserving sync counts and live cache contents. Record both modes' first-repeat RSS and live bytes per warm chunk, with the commit, allocator, profiler, host and filesystem. The remaining part of #325 is to measure how much each source contributes to the gap and check the live and RSS results against the capacity target.
