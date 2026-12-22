# Resident chunk memory

This note lists what one cached chunk costs in memory after a small write, and how to measure it. [Cache and memory](../server/cache-and-memory.md) tells an operator how to size the cache.

## Retained bytes in the sparse write workload

The workload writes one block into each of 16,384 chunks that share 256 large-chunk directories. The sizes are estimates for a 64-bit build.

| State | Bytes |
| --- | --- |
| Payload and presence of the chunk | The full arrays of the table's geometry, also for one present block |
| Version, commit time and coordinate index node | 16 in the chunk, plus one tree node in the index |
| WAL batch | At least 61 for a one-block frame. A flush clears the batch and keeps its capacity. |
| Scratch for the bytes before a write | 2 for each chunk of this workload |
| Open WAL stream | About 130 on the C++ heap. The C library adds its file object and buffer, about 4 KiB on glibc. |
| Prepared WAL directory | About 150 for each large-chunk directory |
| File waiting for the next barrier (relaxed) | About 150. Many files of one directory collapse into one entry. |
| WAL prefix entry (feed slots or archive) | About 160 to 185 for the chunk, plus about 48 for each frame |
| Ring of changed coordinates | 131,104 mapped bytes for each table. It is not on the heap. |

A chunk stores no path. A flush builds the WAL name in 512 characters on the stack, and longer names use one buffer per writing thread.
Closing a stream frees its object and buffer. Streams are limited by `--max-open-wal-streams`, not by the number of cached chunks.

## Measured heap

`fd8331f1`, AMD Ryzen 5 4600H, Linux, GCC 15 Release, 1,024 streams, three runs. Live C++ heap per chunk above an empty store:

| Durability | After load | After a checkpoint of every chunk |
| --- | ---: | ---: |
| `relaxed` | 1,709.9–1,710.1 B | 1,715.0–1,715.2 B |
| `fsync-wal` | 1,720.5–1,721.2 B | 1,715.6–1,716.3 B |

The open streams and the prepared directories explain the difference after load. File buffers of the C library, mapped files and free allocator pages are not in these numbers.

## Reproduce and attribute

Count the heap with the benchmark's own allocator. The [benchmark guide](../../bench/README.md#resident-chunk-heap) shows the build and explains the fields:

```sh
for mode in relaxed fsync-wal; do
  ./build-bench/chunkdb_large_world_heap_bench --scenario sparse-writes --heap-accounting \
    --cache 16384 --repeats 1 --durability "$mode"
done
```

`by_tag` splits the total into WAL paths, the stream pool, prepared directories and the rest.

Process memory (RSS) also contains the allocator's free pages and mapped files. Measure it in a separate process for each run:

```bash
bench=./build-bench/chunkdb_large_world_bench
args=(--scenario sparse-writes --cache 16384 --chunks 5000 --threads 1
      --repeats 1 --output csv --warmup-memory-details --data-dir "$EXT4_PARENT")
"$bench" "${args[@]}" --durability relaxed > relaxed.csv 2> relaxed.log
"$bench" "${args[@]}" --durability fsync-wal > fsync.csv 2> fsync.log
"$bench" "${args[@]}" --durability fsync-wal --max-open-wal-streams 1 > cap1.csv 2> cap1.log
"$bench" "${args[@]}" --durability fsync-wal --trim-warmup > trim.csv 2> trim.log
```

- Compare `rss_bytes_per_warm_chunk` and `wal_streams_after_warmup` in the CSV files.
- The logs split RSS into anonymous, file-backed and shared parts, before and after the load.
- The run with one stream shows the share of the stream pool.
- With glibc, `--trim-warmup` returns free pages to the system and shows how much of the growth was free memory.

To find the call sites, preload gperftools' full `libtcmalloc`, set `HEAPPROFILE` and add `--profile-warmup`. Compare the two profiles with `google-pprof --text --inuse_space --base=BASELINE BENCH WARM`.
Use the same data directory and descriptor limit for all runs, because both change the result.
