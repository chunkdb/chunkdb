# Cache and memory

To size `--max-loaded-chunks`, divide the server's resident memory growth after a warm-up with your own data and durability mode by `chunkdb_loaded_chunks` from SHOW METRICS.
The resident memory sample includes open WAL streams and memory retained by the allocator. Larger chunks, more or wider columns and variable values can increase the cost per chunk. See [Performance](../PERFORMANCE.md#your-workload).
The cache setting also bounds large-chunk containers shared by the tables, including containers being loaded or still held after retirement.
`chunkdb_large_chunk_containers` reports the count, `chunkdb_large_chunk_container_limit` reports its exact limit, and `chunkdb_large_chunk_refusals_total` counts new containers refused at capacity.
A new cache miss that cannot fit returns `BUSY reason=large_chunk_cache_full` before applying a mutation; existing container hits remain usable.
Raise `--max-loaded-chunks` to raise the associated container limit.

`--cache-max-bytes` uses the same per-chunk memory estimate as [SHOW TABLE STATS](../reference/chunks/table-stats.md#table-stats), including the chunk object and its retained value, presence, variable value and offset, chunk-column, WAL batch and write scratch storage.
A chunk is measured when it loads and at each of its checkpoints, so writes that grow variable values between checkpoints are counted late.
A cache miss above the byte limit starts eviction of the coldest chunks across all tables, aiming to reduce measured use to roughly fifteen sixteenths of the limit.
Checkpoint growth queues a bounded eviction pass on the maintenance pool even when background checkpoints are off, and overshoot has no fixed byte or time bound if eviction falls behind or a pass cannot free enough eligible chunks.
Chunks in use and chunks with an unrepaired WAL are skipped during eviction.

## WAL streams

The shared `--max-open-wal-streams` limit defaults to 1,024 across all tables. The POSIX descriptor limit can lower it. Include stream buffers and allocator retention when measuring resident memory. See [Performance](../PERFORMANCE.md#your-workload).
