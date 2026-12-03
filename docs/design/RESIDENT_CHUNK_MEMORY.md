# Resident chunk memory in sparse writes

The first repeat at `0645b43` measured 1,380 B in relaxed and 2,390 B in fsync-wal per warm chunk. The 1,010 B difference is current process RSS growth divided by 16,384 loaded chunks. It includes allocator retention and store startup. The fsync-wal row is above the 2 KiB target in #25. Live heap growth for that run is still unknown. [2026-11-08 Linux/ext4 record](../releases/PERFORMANCE_HISTORY.md#recorded-for-the-20-engine-2026-11-08-linuxext4)

## What the benchmark does

The RSS benchmark takes its baseline before opening a fresh store and samples again after one changed `SetBlockBits` per chunk, before launching the workers that write the next 5,000 chunks. Warm-up runs on the caller thread and fills the cache without eviction. Each chunk gets two changed payload bytes and one changed presence byte. One frame per chunk is below both checkpoint thresholds and below the relaxed group-commit threshold of eight. In the measured revision, see `0645b43:bench/large_world_bench.cpp:402,454–491` and `0645b43:src/block_ops.cpp:137–148`. That revision kept each store alive after the repeat unless `--close-store` was set. The current benchmark closes the store after sampling. [Configuration](../../bench/large_world_bench.cpp#L569), [warm-up](../../bench/large_world_bench.cpp#L601), [ordinary mutation commit](../../src/block_ops.cpp#L184)

Both modes take the cache map, large-chunk, live-instance registry and chunk locks for these cold writes. Both build the image and WAL names and probe the fresh storage, admit the same chunk object and cache entries, and allocate the 512 B payload and 32 B presence buffers. The write retains a two-byte before-image scratch buffer per chunk and uses thread-local after-image scratch. Both modes grow a per-chunk WAL vector for the same two-span frame. A successful fsync-wal flush calls `clear()` and retains the vector's capacity, while relaxed retains the frame in the same capacity. The current `cache_charge_before_bytes` estimate uses the charge computed at admission, before those writes, and excludes dynamic filesystem paths and stdio streams. See [cache admission](../../src/chunk_cache.cpp#L271), [cache charge](../../src/chunk_cache.cpp#L167), [bit write](../../src/block_ops.cpp#L306), and [flush completion](../../src/wal_writer.cpp#L637). The corresponding measured paths are `0645b43:src/chunk_cache.cpp:123–232,300–310,456–486`, `0645b43:src/block_ops.cpp:230–294`, and `0645b43:src/wal_writer.cpp:519–522`.

## Where the modes differed in the original RSS run

1. **A stored WAL path for each chunk that flushes.** fsync-wal builds and assigns `chunk->wal_path` when it first opens the WAL. Closing a stream on pool replacement releases the stream while keeping the chunk and its path. At the warm boundary this gives one populated path per fsync-wal chunk and zero in relaxed. A path owns native string storage and may also allocate storage for its components. The first open in each large-chunk directory also retains one parent-directory cache key. These costs are visible as live allocations from the path builder and directory cache. A pool-cap change should move the stream allocation stacks while leaving the path stacks close to the same total. See [stream open](../../src/wal_stream_pool.cpp#L400), [stream close](../../src/wal_stream_pool.cpp#L486), and [parent cache](../../src/wal_stream_pool.cpp#L295). At the measured revision, see `0645b43:src/wal_stream_pool.cpp:219–266,275–305,424–444`.
2. **Open stream storage and pool entries.** Each open WAL has a `WalAppendStream`, a POSIX `FILE` and its stdio write buffer, and a pool map node and LRU node. The default cap is 1,024, subject to the descriptor reserve, and each new open after saturation closes a previous stream. The fsync-wal warm-up should reach the effective cap, while relaxed should report zero. The default cap covers one stream for every 16 resident chunks in the recorded workload. To account for the entire RSS gap this component would have to contribute 16,160 B per open stream. With a cap of one, a run that reached 1,024 should have 1,023 fewer live streams and corresponding pool entries. Compare the reported counts and the live bytes rooted at `fdopen`, `fwrite` and pool reservation. The recorded implementation used the same POSIX stdio and bounded pool in `0645b43:src/wal_stream_pool.cpp:159–215,328–342,521–585`. [POSIX stream I/O](../../src/wal_stream_pool.cpp#L195), [pool reservation](../../src/wal_stream_pool.cpp#L582), [descriptor cap](../../src/store_resources.cpp#L45)
3. **Cold-load directory scans.** The recorded row-major warm-up fills 256 directories with 64 chunks each. The first fsync-wal write creates the directory and its first WAL. The next 63 cold loads in that directory each run `CleanupAtomicTmpArtifacts`, check the entry type and compare the filename against the image's temporary-file prefix. That is 16,128 directory scans (256 × 63) and 516,096 visits to existing WAL entries (256 × (1 + … + 63)). In relaxed mode the directories are absent through the sample, so the cleanup returns after the parent probe. Compare cumulative allocation objects and bytes under `CleanupAtomicTmpArtifacts` in the paired profiles. The counts establish extra work, and the effect on retained allocator pages needs a separate measurement. The recorded paths are `0645b43:src/chunk_cache.cpp:456–486` and `0645b43:src/atomic_write.cpp:86–142`. [Cold load](../../src/chunk_cache.cpp#L629), [directory scan and filename check](../../src/atomic_write.cpp#L106)
4. **WAL creation and sync churn.** On the observed Linux path each first flush opens the WAL, writes and flushes a header and a frame, opens the file again for `fdatasync` and opens its parent for `fsync`, then closes the two sync descriptors. Preparing the first WAL in a directory also does filesystem work to establish the directory's durability. The stream pool takes a parent-cache mutex and a pool mutex, reads the steady clock on reservation, and takes the previous chunk's lock to retire its stream once full. Path assembly, parent lookup and WAL header encoding allocate transient storage. Replaced stream allocations are also freed during warm-up and can leave resident allocator pages. On current main each file or directory sync on this path checks native identity with `fstat` and registers a stack entry under the durability-state mutex on entry and exit. This is additional work relative to the recorded revision. Successful POSIX sync closes now defer building the diagnostic string until an error. On the recorded libstdc++ build this removes one temporary heap allocation per synced file close and one per synced directory close, including two per fresh fsync-wal WAL plus the closes from first directory preparation. All those labels were already dead at the warm-up sample. Compare cumulative allocation counts before and after for those call stacks. The recorded paths are `0645b43:src/wal_writer.cpp:412–482` and `0645b43:src/durability_io.cpp:386–425,593–649`. [Flush and sync](../../src/wal_writer.cpp#L524), [POSIX sync](../../src/durability_io.cpp#L785), [registration](../../src/durability_io.cpp#L179), [close](../../src/durability_io.cpp#L542)

The fsync-wal success path bypasses the unsynced file and directory tracking used by a relaxed flush. Relaxed never reaches that tracking during this warm-up. The measured revision's snapshot generation guard touched a store-wide mapped counter, with bookkeeping reused by the writer thread. Current main also writes to a bounded mapped coordinate ring on each flush. This can add file-backed RSS to the current fsync-wal run. Ordinary kernel cache for WAL files written through stdio is separate from process RSS. See [the flush branch](../../src/wal_writer.cpp#L556) and [the current mapped ring](../../src/snapshot_generation.cpp#L337), compared with `0645b43:src/snapshot_generation.cpp:274–305,684–717`.

## Retained bytes in the sparse-write workload

This inventory describes the reference build with cached per-chunk paths. The estimates use 64-bit types and the 16,384-chunk workload with 256 populated large-chunk directories. Actual container sizes and path capacities depend on the C++ library. [Counting benchmark commands and fields](../../bench/README.md#resident-chunk-heap)

| State | Difference at the sample boundaries | Estimated bytes and source |
| --- | --- | --- |
| Per-chunk WAL path | fsync-wal fills `wal_path` on the first flush. Both pool retirement and checkpoint close the stream while retaining this path. A relaxed chunk with a preexisting WAL or a flushed batch can populate the same field. | One native string buffer per flushed chunk, roughly `(capacity + 1) * sizeof(path::value_type)` beyond inline storage. Add any heap-allocated path components and their strings. A 100-character POSIX path costs about 100 B for the name alone and can cost several hundred bytes on a library that stores parsed components. The inline path object is common. [Path member](../../include/chunkdb/chunk_store.hpp#L1593), [first flush and reuse](../../src/wal_stream_pool.cpp#L415), [close](../../src/wal_stream_pool.cpp#L486), [WAL replay](../../src/chunk_cache.cpp#L774) |
| Open WAL streams and shared pool | fsync-wal holds up to the effective stream cap after load. Relaxed holds zero in this pass. The checkpoint pass closes the streams and erases their map and list nodes. The map retains its reusable bucket array. The pool belongs to a table's standalone resources in this benchmark and can be shared across server tables. | About 40 B for the `WalAppendStream` handle, error, optional size and unflushed byte count, 56–64 B for the hash node (48 B of key and stream state plus links and optional hash), 24 B for the LRU node, and roughly 8–9 B of bucket capacity per stream at the default cap. This is about 130 B of C++ heap per open stream or 8 B per resident chunk at 1,024 open streams. About 0.5 B per resident chunk in buckets can remain after checkpoint. POSIX `fdopen` and `fwrite` add a C stdio object and buffer, typically a few hundred bytes and 4 KiB respectively on glibc with 4 KiB file blocks. These C allocations fall outside the counter. Windows uses a native handle and `WriteFile`. [Stream type](../../include/chunkdb/wal_append_stream.hpp#L50), [Windows writes](../../src/wal_stream_pool.cpp#L136), [POSIX stream](../../src/wal_stream_pool.cpp#L195), [pool state](../../include/chunkdb/chunk_store.hpp#L2697), [pool insertion](../../src/wal_stream_pool.cpp#L599), [stream cap](../../src/store_resources.cpp#L45), [pool erase](../../src/store_resources.cpp#L154), [checkpoint close](../../src/checkpoint.cpp#L427) |
| Per-table directory caches | fsync-wal records one prepared WAL parent per directory during warm-up and keeps the keys after checkpoint. The in-flight preparation set removes its nodes and can retain buckets after its first use. Both modes populate the separate image directory cache in this checkpoint pass because each chunk publishes its first durable count. | Per key, about 32 B for the string object, 8–16 B of hash node overhead, roughly 8 B per bucket, and `capacity + 1` B for a long narrow string. A key with a roughly 100 B buffer adds about 150 B per directory or 2–3 B per chunk at 64 chunks per directory. At single-writer warm-up the preparation set has room for one entry plus growth-policy slack, a fixed cost per table. [WAL cache](../../include/chunkdb/chunk_store.hpp#L1941), [preparation](../../src/wal_stream_pool.cpp#L295), [image cache](../../src/checkpoint.cpp#L182), [durable count and image](../../src/checkpoint.cpp#L376) |
| WAL batch and reserved vectors | Both modes build the same frame in a per-chunk byte vector. Fsync-wal clears the vector after appending and syncing. Relaxed keeps the one frame until the checkpoint absorbs it into the image. Both keep reusable capacity. Before-image scratch and the chunk registries also grow in both modes. Background checkpoint queues stay empty in the benchmark. | Zero extra capacity attributable to fsync-wal for these identical first frames. The frame uses at least 61 B of capacity in the default raw schema (32 B fixed header, 4 B header CRC, two 9 B span prefixes, 3 B span data and a 4 B trailer). The before-image scratch holds 2 B per chunk. [Chunk members](../../include/chunkdb/chunk_store.hpp#L1591), [scratch](../../src/block_ops.cpp#L306), [frame append](../../src/block_ops.cpp#L374), [frame sizes](../../src/chunk_store_internal.hpp#L98), [successful flush](../../src/wal_writer.cpp#L637), [checkpoint reset](../../src/checkpoint.cpp#L529), [maintenance queue](../../include/chunkdb/chunk_store.hpp#L1927) |
| Sync bookkeeping and pending-sync sets | Both writable modes allocate one `DurabilitySyncState` per table. Active sync entries live on callers' stacks. Chunk flags and counters and table fences, locks and counters have the same layout in both modes. Successful synced appends bypass the unsynced sets. Neither first-write warm-up populates them. The fresh relaxed checkpoint pass records one pending directory per large-chunk directory even though publishing the first count syncs the image. Other relaxed flushes or checkpoints can leave a pending file key per chunk and directory keys as well. | Zero extra retained bytes in fsync-wal. About 112 B per table for the shared sync state type on Linux x86-64, and one byte plus possible padding per chunk flag in both modes. A pending key has the same order of cost as a cached parent key, about 150 B per tracked file or directory for a roughly 100 B name buffer. The bounded sets can collapse file keys into directory sweeps. [Sync state type](../../src/durability_io.hpp#L40), [both writable modes](../../src/chunk_store.cpp#L443), [stack entries](../../src/durability_io.cpp#L179), [chunk flags](../../include/chunkdb/chunk_store.hpp#L1580), [pending sets](../../include/chunkdb/chunk_store.hpp#L1827), [WAL branch](../../src/wal_writer.cpp#L583), [checkpoint removal](../../src/checkpoint.cpp#L474), [pending file and directory keys](../../src/barrier.cpp#L299) |
| Version and revision state | Both modes keep chunk version and commit time plus the coordinate index's revision and checkpoint count state. Both use one version clock per table. There is no fsync-wal-only revision map in this workload. The optional feed/archive WAL prefix index tracks appended frames in either mode when it is active, so per-write flushes can populate it earlier in fsync-wal. | Zero extra bytes in this benchmark. The chunk stores two 8 B revision/time values, and its common index node stores an 8 B atomic revision and an 8 B checkpoint count revision among its fields. With feed/archive recording active, a prefix entry is roughly 160–185 B for the coordinate tree node and shared entry plus about 48 B per indexed frame on a typical Linux x86-64 library. [Chunk version and time](../../include/chunkdb/chunk_store.hpp#L1563), [coordinate index node](../../src/chunk_coordinate_index.hpp#L46), [table clock](../../include/chunkdb/chunk_store.hpp#L1782), [optional WAL prefix](../../src/wal_writer.cpp#L552), [prefix types](../../src/feed_prefix.hpp#L35), [checkpoint truncation](../../src/feed_prefix.cpp#L203) |
| Snapshot publication | Both writable modes use the same file-backed coordinate ring. Fsync-wal touches it immediately during every flush, and relaxed also touches it at checkpoint. The caller's snapshot guard stack retains capacity for nesting. | 131,104 B of mapped ring address space per table with up to 32 B per ring entry, excluded from the heap counter. The first bracket on a thread can grow its vector by one 8 B pointer, a fixed cost for this caller unless the stack already has capacity. [Mapping dimensions](../../src/snapshot_generation.cpp#L78), [coordinate writes and guard stack](../../src/snapshot_generation.cpp#L772) |

Successful flushes clear the live batch and keep its capacity for the next append. The parent directory cache records completed preparation, pending-sync sets preserve the next barrier's work, and the revision state and mapped publication ring support recovery and readers.

## What the counting run isolates

At `98346d78`, the difference between the mode medians was 908.3 B/chunk after load (14.88 MB over 16,384 chunks). After the checkpoints all streams were closed, and the difference was still 898.2 B/chunk (14.72 MB). This leaves about 99% of the gap with the stream objects, list nodes and map nodes gone. Checkpoints also populate the image directory cache in both modes and add pending directory syncs in relaxed, so the net heap change at checkpoint includes those costs. [Measurement settings and ranges](../SERVER_FLAGS.md#wal-streams-and-resident-chunk-memory), [stream close](../../src/checkpoint.cpp#L430), [image directory cache](../../src/checkpoint.cpp#L405), [pending directory sync](../../src/checkpoint.cpp#L474)

The checkpointed fsync-wal runs held 49,154 more live allocations than relaxed, or about three per resident chunk. At `98346d78` the first pooled WAL flush cached a path in the chunk and the parent cache kept one key per large-chunk directory. That makes the native path string and parsed components the main candidate. The recorded measurements aggregate all C++ allocations.

The pool keeps the POSIX stdio buffer for reuse by the next `fwrite`. `fflush` drains it on each completed append, and closing the stream frees it. The WAL batch vector is separate and belongs to the chunk in both modes. It grows to encode actual frames and clears on a successful flush or synchronous checkpoint while retaining capacity for the next frame. [Buffered writes and flush](../../src/wal_stream_pool.cpp#L237), [append sequence](../../src/wal_writer.cpp#L703), [batch clear](../../src/wal_writer.cpp#L637), [checkpoint reset](../../src/checkpoint.cpp#L529)

## WAL path storage during a flush

Chunks and pooled streams hold no path objects. Closing a stream for pool replacement or checkpoint frees its stream object and stdio buffer and erases its map and LRU nodes. The shared map retains reusable bucket capacity, and prepared WAL directories retain their keys. With a closed stream, the chunk keeps a flag for whether the rollback baseline needs a WAL size probe. The probe preserves the acknowledged prefix when a reopened stream fails after a partial append. [Chunk state](../../include/chunkdb/chunk_store.hpp), [WAL flush and rollback](../../src/wal_writer.cpp), [stream pool](../../src/wal_stream_pool.cpp), [pool erase](../../src/store_resources.cpp)

An ordinary flush copies the table root and formats the large-chunk and chunk coordinates into 512 native characters of stack storage. Longer names grow one reusable buffer per writing thread. The size probe, stream open, append and file sync borrow the same name. Stream hits and misses both format the name, and repeated misses require no new pathname allocation. The parent-directory preparation still runs on stream opens. A conditional write or transaction uses one owning path per affected chunk for its boundary, size probe, append and rollback. Reads and writes that only enqueue a batch do not format a flush path. [Path builder](../../src/file_layout.cpp), [flush](../../src/wal_writer.cpp), [conditional writes](../../src/chunk_ops.cpp), [transactions](../../src/txn_commit.cpp)

### Tagged heap comparison

The reference run at `98346d78` used a Ryzen 5 4600H with Linux, GCC and libstdc++ 15.2, a Release build, ext4 and a soft limit of 65,536 descriptors. It interleaved three independent runs per mode with 16,384 chunks, one sparse write per chunk and the default 1,024-stream cap. Bytes are live C++ heap growth from the empty-store baseline, divided by the number of resident chunks.

| Durability | Before, after load (B/chunk) | Before, after checkpoint (B/chunk) |
| --- | ---: | ---: |
| `relaxed` | 1,757.8–1,758.1 | 1,762.9–1,763.2 |
| `fsync-wal` | 2,664.7–2,667.8 | 2,659.7–2,662.8 |

Repeat with the same command, filesystem, data-directory parent and descriptor limit on the reference and current builds. For a tagged reference build, apply the benchmark and build wiring and the same tag scopes in `ChunkWalPath` and the stream pool to the reference sources, keeping the reference path lifetime. The original aggregate run provides the before values above.

```sh
for mode in relaxed fsync-wal; do
  ./build-bench/chunkdb_large_world_heap_bench --scenario sparse-writes --heap-accounting \
    --cache 16384 --repeats 1 --durability "$mode" --data-dir "$EXT4_PARENT"
done
```

Record `by_tag.<tag>.live_heap_bytes_per_chunk` at load and checkpoint for each mode. Each row's tag values sum to its aggregate `live_heap_bytes_per_chunk`.

| Tag | Expected live bytes in the reference workload | Expected live bytes with native flush paths |
| --- | --- | --- |
| `wal_path` | One name and its parsed components per fsync-wal chunk at both samples. Zero retained paths in relaxed. | 0 B/chunk in both modes for paths that fit the flush stack buffer. Longer roots can retain one overflow buffer per writer thread, independent of the stream cap and the resident chunk count. |
| `wal_stream_pool` | About 8 B/chunk at load in fsync-wal and about 0.5 B/chunk in reusable buckets after checkpoint. Zero in this relaxed run. | The same per-stream objects, map and LRU nodes and bucket capacity apply. |
| `wal_parent_cache` | Roughly 2–3 B/chunk in fsync-wal with 64 chunks per directory and a roughly 100 B key, at both samples. | The same directory cache and bucket capacity apply. |
| `other` | Includes chunk objects, batch capacity and pending-sync tracking. | Includes the smaller chunk object in both modes. |

The tag rows are layout estimates. The tagged reference and current measurements are pending. The heap counter excludes direct C allocations, including POSIX stdio, and process mappings. Repeat fsync-wal with `--max-open-wal-streams 1` to check the stream-pool cost at a lower open count. Path bytes should stay flat as more resident chunks retire their streams. [Benchmark fields](../../bench/README.md#resident-chunk-heap)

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

Compare the same command, mode and cap across the before and after builds. Record both modes' first-repeat RSS and live bytes per warm chunk with the revision, hardware, OS, compiler, allocator, profiler and filesystem.
