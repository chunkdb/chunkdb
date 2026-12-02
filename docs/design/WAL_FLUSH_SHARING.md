# Concurrent writes in fsync-wal

Issue [#430](https://github.com/chunkdb/chunkdb/issues/430) recorded three `world` runs at `f1bdea20` on Linux/ext4 and a SATA SSD with write-back caching. With 16 connections and pipeline depth 1, throughput was 7,425–7,516 requests/s, p50 was 2.29–2.30 ms and p99 was 5.61–5.68 ms. Each run completed 3,784 `SET BLOCK` and 96 `SET CHUNK` requests and flushed 3,591–3,603 WAL batches (about 1.08 write requests per batch flush). The device reported 1,083–1,100 cache flushes in about 0.67 s. The same relaxed workload reached 122,469–124,170 requests/s.

## Current write path

1. The statement worker calls `ExecutePlanned` synchronously. `SET BLOCK` enters `SetBlockByIndex`. The benchmark sends whole-state `SET CHUNK` without a condition or projection, so it enters `WriteChunkState`, locks the target regular chunk, and calls `ApplyChunkStateLocked`. Both writes hold their chunk's exclusive lock through `FinishOrdinaryMutationLocked`. An unchanged block write returns its current revision without staging a frame. [Worker](../../src/server_connection.cpp#L171) · [Block dispatch](../../src/engine_cql.cpp#L3047) · [Benchmark chunk command](../../bench/server_bench_lib.cpp#L1305) · [Chunk dispatch](../../src/engine_cql.cpp#L3255) · [Block lock](../../src/block_ops.cpp#L584) · [No-op block write](../../src/block_ops.cpp#L1272) · [Chunk lock](../../src/chunk_ops.cpp#L517) · [Whole-state mutation](../../src/chunk_ops.cpp#L545) · [Ordinary flush decision](../../src/block_ops.cpp#L184)
2. Each regular chunk has its own `C_<coordinates>.wal` under the containing large chunk's `L_<coordinates>` directory. The WAL header identifies the regular chunk and replay validates that identity. `--max-open-wal-streams` caps cached handles across the catalog. At capacity the pool retires an idle stream or waits for capacity. The pool mutex is released before I/O on the incoming stream. The limit does not combine files or determine batch size. [WAL paths](../../src/file_layout.cpp#L108) · [WAL replay](../../src/wal_stream_replay.cpp#L188) · [Stream open](../../src/wal_stream_pool.cpp#L400) · [Capacity handling](../../src/wal_stream_pool.cpp#L582) · [Catalog resources](../../src/table_catalog.cpp#L1450)
3. The ordinary relaxed path stages a batch in the chunk's memory and drains it when `wal_group_commit_updates` is reached, subject to checkpoint ownership. This is a per-chunk mutation count, with a default of 8, and other boundaries such as eviction can drain a partial batch. In `fsync-wal` and `fsync-checkpoint`, `sync_required` triggers a flush on every changed ordinary write, regardless of this threshold. There is no timed window or cross-chunk queue. Writers targeting the same chunk wait on its lock through the flush. [Decision](../../src/block_ops.cpp#L184) · [Default](../SERVER_FLAGS.md#persisted-table-options) · [Eviction](../../src/eviction.cpp#L283)
4. `FlushWalBatch` saves the prior file boundary, appends the staged frame, and flushes the stream buffer. On the same worker, `SyncWalAppend` synchronizes the opened WAL file by path. A new file also requires synchronization of its parent directory after the file sync. Preparing a large-chunk directory can require another sync of that directory's parent. Linux uses `fdatasync` for the WAL with `fsync` on `EINVAL` and uses `fsync` for the directory. macOS requests `F_FULLFSYNC` with `fsync` for unsupported operations. Windows uses `FlushFileBuffers` on the opened file or directory handle. The durability-state mutex protects registration and only waits for a sync already active on the same native object. [Append and decision](../../src/wal_writer.cpp#L524) · [File then directory sync](../../src/wal_writer.cpp#L731) · [Parent preparation](../../src/wal_stream_pool.cpp#L295) · [POSIX calls](../../src/durability_io.cpp#L564) · [Windows calls](../../src/durability_io.cpp#L474) · [Sync registration](../../src/durability_io.cpp#L183)
5. After the required syncs succeed, the flush increments `wal_batch_flushes` and clears the batch. The ordinary mutation publishes its version and in-memory state and runs any due inline checkpoint work before returning to the reply path. A failed append or sync enters WAL-tail repair, with live native sync failures fencing the table. Conditional chunk writes and explicit transactions have their own durable rollback boundaries and decisions. [Flush completion and repair](../../src/wal_writer.cpp#L596) · [Mutation completion](../../src/block_ops.cpp#L203) · [Conditional decision](../../src/chunk_ops.cpp#L181) · [Transaction append](../../src/txn_commit.cpp#L320)

The benchmark therefore runs one engine batch flush and one WAL file sync for each changed ordinary write, even when other workers have writes ready. Workers for different chunks can overlap their file syncs. Each still needs its own file covered, including when the files share a directory. Successful no-op requests explain why the request-to-batch ratio is slightly above 1. The device cache-flush count is a separate observation at the block-device layer.

Sharing a durability operation across different chunk streams requires a recoverable shared durability point. A queue that drains by calling the same per-file syncs would still do one WAL file sync per changed write in this workload. A shared redo stream would need to carry the committed data until the regular chunk files are independently durable. Its recovery and reclamation would have to account for checkpoints, explicit barriers, conditional and transaction boundaries, and archive, slot and backup readers. The existing commit group design syncs member files before its decision in synced modes, so reusing its decision log alone would still require those syncs. [Commit groups](COMMIT_GROUPS.md) · [Durability contract](../DURABILITY_CONTRACT.md)

## Remeasurement

Use the same persistent filesystem, geometry, pipeline depth and failpoint build setting for both builds. On Linux, point `TMPDIR` at an existing directory on the test device. Run the measured workload and its single-writer control on both builds.

```sh
for bench in BEFORE_BUILD_DIR/chunkdb_server_bench AFTER_BUILD_DIR/chunkdb_server_bench; do
  for writers in 16 1; do
    "$bench" --server-mode spawn --tests world --keyspace 2048 \
      --clients "$writers" --server-workers "$writers" --pipeline 1 \
      --durability-mode fsync-wal --requests 5000 --system-stats --output json
  done
done
```

Use the current comparator for both sides. The paired profile reports p50 and p99 and gates requests/s against the before build using the existing 5% paired budget. It requires `system.engine_wal_batch_flushes` in each raw result. For a baseline that predates `engine_wal_writes_per_flush`, divide `request_mix.set_block + request_mix.set_chunk` by that count. This reproduces the original request-based figure, which includes no-ops.

```sh
AFTER_BUILD_DIR/chunkdb_budget_compare BEFORE_BUILD_DIR BEFORE_BUILD_DIR \
  --profiles fsync-wal-world --noise-floor --window-id WINDOW \
  --markdown noise.md --json noise.json
AFTER_BUILD_DIR/chunkdb_budget_compare BEFORE_BUILD_DIR AFTER_BUILD_DIR \
  --profiles fsync-wal-world --noise-reference noise.json --window-id WINDOW \
  --markdown wal-budget.md --json wal-budget.json
```

Record before and after requests/s, p50, p99, completed writes, WAL batch flushes and device cache flushes when available. Assess the sharing target using `system.engine_wal_changed_writes_per_sync`, which counts only mutations covered by completed batch durability operations. The 16-client target is at least four changed writes per sync on average, at least twice the baseline requests/s and p99 no worse than baseline. Compare the single-writer latency separately. The engine change needs to account for each shared durability operation once, add sharing and p99 gates to the budget, and test cross-stream sharing, failures and restart recovery for acknowledged writes.
