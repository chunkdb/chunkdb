# Coordinate hashing and chunk registries

The server uses this design for every cached chunk lookup.

## Hash

Both coordinate hashers mix each signed axis with its own finalizer, then combine the results with rotations and XOR.
A process seed comes once from the operating system's random source. Three axis salts and the mixed value for `z = 0` are derived from it once and copied into each hasher.
If the seed cannot be read, no map can be used. There is no fixed fallback seed, and a lookup does no random work.
Equality and order always compare the exact coordinates. Hashes are never stored on disk.
A hasher also accepts an explicit seed, for tests and benchmarks.

## Flat registry

The large-chunk registry of a table and the chunk registry of each large chunk use `FlatChunkRegistry` ([source](../../include/chunkdb/detail/flat_chunk_registry.hpp)).

- Each slot holds the full hash, the coordinate and the chunk owner. Chunks are allocated separately, so growth never moves a chunk.
- The registry has a power-of-two number of home slots and grows at half occupancy.
- An entry sits at most `min(16, home slots / 2)` places after its home. Each home keeps a bit mask of the places its entries use, and a lookup visits only those.
- An entry that fits nowhere in that window goes to a tail at the end of the array. An AVL tree over hash and coordinate indexes the tail.
- Erase clears the slot and its bit. It leaves no tombstone and allocates nothing. The array keeps its size.
- Growth builds the new array first and publishes it after every allocation succeeded.

A caller copies the owner while it holds the lock and never keeps a slot address after it unlocks.

## Point reads

A warm point read holds the registry lock, tries the large chunk's lock, copies one chunk owner and releases both. If the large chunk is busy, or the chunk is not cached, it uses the ordinary loader.
The chunk lock is one atomic word. An uncontended shared lock takes one compare-and-swap, and its release one subtraction. Waiters use the lock's mutex and condition variable, which honor cancellation and deadlines.

## Limit on large chunks

Tables that share `StoreResources` also share a limit on large-chunk containers.
For a chunk capacity `L` and an eviction lower watermark `W`, the limit is `L + max(L - min(W, L), 1) + 1`. The last place lets a miss load before eviction picks its victim.

- A new container reserves its place before it is published. The place returns when the last owner releases the container.
- At the limit, containers that exist stay usable. A miss that needs a new one is refused with `BUSY reason=large_chunk_cache_full`, takes no revision and changes nothing.
- The reservation does no file work and does not wait.
- A failed first load removes the empty container again.
- Tombstone compaction checkpoints cold chunks outside the cache, so this limit cannot stop it after its decision.

Metrics report the current count, the limit and the refusals. The limit follows `--max-loaded-chunks` and has no flag of its own.

## Measurements

`chunkdb_chunk_map_bench` at `8216a8c0`, 16,384 loaded chunks of 16 x 16 blocks of 15 bits, relaxed mode. AMD Ryzen 5 4600H, Linux, GCC 15.2 Release, one pinned CPU, eight processes of 15 runs. Medians in ns per operation:

| Operation | One chunk | Many chunks |
| --- | ---: | ---: |
| The two registry lookups alone | 45.5 | 165.4 |
| Point read | 93.5 | 349.5 |
| Point write | 1,970.6 | 2,484.9 |

At `ae9584f7` on the same machine the registry with 256 entries used 148 bytes per entry and the one with 64 entries used 161.

## Run the benchmark

```sh
./build/chunkdb_chunk_map_bench --chunks 16384 --ops 204800 --runs 15 --data-dir "$BENCH_DIR"
./build/chunkdb_chunk_map_bench --chunks 16384 --ops 204800 --runs 15 --lookup-seed 1 --lookup-seed 2
./build/chunkdb_chunk_map_bench --mixed-3d --chunks 256 --ops 204800 --runs 15 --data-dir "$BENCH_DIR"
```

The first command times reads, writes and lookups in a store. The process seed differs on each start, so compare several processes and alternate the builds.
The second compares registry layouts in memory for fixed seeds. The third uses 3D chunks with a nonzero `z`.
`--lookup-breakdown` times the single stages, and `--replica-hash-seed N` repeats a seed that an earlier run reported.
