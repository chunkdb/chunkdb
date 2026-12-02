# Shared durability log

Issue [#430](https://github.com/chunkdb/chunkdb/issues/430) recorded three `world` runs at `f1bdea20` on Linux/ext4 and a SATA SSD with write-back caching. With 16 connections and pipeline depth 1, throughput was 7,425–7,516 requests/s, p50 was 2.29–2.30 ms and p99 was 5.61–5.68 ms. Each run completed 3,784 `SET BLOCK` and 96 `SET CHUNK` requests and flushed 3,591–3,603 WAL batches (about 1.08 write requests per batch flush). The device reported 1,083–1,100 cache flushes in about 0.67 s. The same relaxed workload reached 122,469–124,170 requests/s.

Every regular chunk has its own WAL. Both synced modes currently sync that file on each changed ordinary write, even with other chunks ready to commit. The per-chunk batching threshold applies to relaxed writes. The stream pool limits open files and does not combine their durability operations. The benchmark's request count includes no-ops. Device cache flushes are a separate measurement. [Ordinary writes](../../src/block_ops.cpp) · [WAL append](../../src/wal_writer.cpp) · [Stream pool](../../src/wal_stream_pool.cpp)

## Scope and rollout

One log belongs to one table data directory and its epoch. The format is owned by table incompat bit `0x10000`, `shared_durability_log`. Part 1 provides the writer, recovery and checkpoint coverage under the bit, with a single retained segment. It is exercised on explicitly prepared standalone writer stores. Directory activation, catalog admission, online read-only and maintenance tools need support before rollout. A marked writer uses the log in both `fsync-wal` and `fsync-checkpoint`, which have the same per-write durability rule. Relaxed, follower and multiple-process opens of marked stores are refused in the first stage. Default creation will first opt in new `fsync-wal` directories only, after reclamation and reader admission are ready.

## Format

The table-local `.chunkdb.durability/` directory holds `segment-0000000000000001`. Its 40-byte header contains magic `CKDL`, version u16 = 1, dimensions u8, a zero reserved u8, the 16-byte table epoch, the segment number u64 = 1, a zero reserved u32 and CRC32 over the first 36 bytes. The directory and initial header are published durably before the first append. Recovery checks the segment's owner and rejects unexpected entries.

Each record starts with a 44-byte header. It contains magic `CKDR`, three signed i64 chunk coordinates (z = 0 in 2D), u64 WAL boundary, u32 payload length and CRC32 over the first 40 bytes. A nonzero length encodes a single complete ordinary WAL frame and is followed by that frame and its CRC32. Boundary zero says to create or check the WAL header before the first frame. Other boundaries are offsets from byte zero of the chunk WAL and must be at or after its header. A zero length and zero boundary encode coverage of earlier records for that chunk, with no payload or trailer. All integers are little-endian.

## Group commit

Under the chunk lock, prepare feed-prefix state, append the ordinary frame to its chunk WAL and record the unsynced file and, when created, its directory. The writer submits the frame bytes and pre-append boundary to the shared log. The first submitter detaches the waiting list and becomes leader. It writes the detached list in order and syncs once using the existing durability I/O. The queue lock is released during writes and sync. A submitter retains its borrowed bytes and waits for its own list to complete. Arrivals during the sync join the next list. The uncontended writer takes leadership immediately. There is no timer.

Success makes every record in the list durable before its writer publishes the mutation and replies. A log write or sync failure fences the table, rejects outstanding submissions and attempts to remove the failed list from the log. The ordinary WAL append repair also attempts a durable rollback of each rejected chunk tail. A failure to establish either rollback leaves the outcome unknown. A process crash can leave a valid durable record before its reply is sent. Recovery uses surviving records and cannot determine which replies a client received.

## Recovery and checkpoint coverage

Writer recovery scans the log after opening the snapshot recovery generation, before intent recovery applies changes and before coordinate discovery or lazy chunk replay. It checks the header, bounds, frame encoding and record checksums. A short final header or body and a bad payload checksum on the final record are cut at the record start and the cut is synced. A fully present malformed header, invalid frame or bad checksum before a later record is damage. The pass records the latest coverage position per chunk.

In log order, for each uncovered frame, recovery validates the owning native WAL and checks bytes at the recorded boundary. It skips a matching complete frame and tracks its native file and directory for barriers. It restores a missing or torn range only when the checked WAL prefix ends at that boundary or it can recreate the header before the first frame. Later native bytes retain their offsets even when storage persisted them ahead of an earlier range. Recovery syncs repaired WAL bytes and the required directory entries before ordinary replay. A different intact frame at the same boundary, a gap in the prefix or a damaged prefix is refused. The same log can be scanned again after a recovery interruption.

Checkpoint coverage prevents replay into a new WAL that reused the old file's offsets. With the chunk lock held, the checkpoint syncs the WAL and its directory entries, then appends and syncs a coverage record, before reaching the existing checkpoint or collection publication. The old WAL is durable until normal checkpoint publication makes its replacement authoritative. A failed coverage sync prevents checkpoint publication. Ordinary intents and transaction rollback already establish a durable WAL prefix under the corresponding chunk lock and preserve it.

## Reclamation

Part 1 retains segment 1. The next part rotates segments and retires a consecutive prefix after all its WAL ranges are independently durable. The proof must include the correct WAL generation and parent-directory durability. Checkpoint coverage supplies one such proof. Eviction, background drains and barriers can supply others when they finish syncing the covered native generation. Record the retirement cut durably before unlinking any segment, then sync the segment directory. Recovery starts at that cut and tolerates any subset of retired files surviving. It refuses holes in the remaining prefix. FLUSH WAL and barriers still make the ordinary WAL files and namespace durable using the unsynced set. They do not wait for physical log deletion.

Account for segment bytes in disk admission and space reporting before enabling the log in the catalog. Crash tests for reclamation must interrupt both publication of the retirement cut and unlinking the retired files.

## Other paths

| Path | Current rule and follow-up |
| --- | --- |
| Conditional chunk writes | Keep their existing durable WAL boundary and intent. The boundary sync must cover preceding shared-log writes for the chunk. Preserve shared-log frames on rollback. |
| Explicit transactions | Keep their native WAL syncs and decisions. Rollback preserves the durable prefix. Recovery restores shared frames before resolving native intents. |
| Commit groups | Keep their own journal and native WAL certificates. Any owner recovery that scans member WALs before table open must first reconcile shared-log records. |
| Slots | Keep using materialized per-chunk WAL bytes and the existing publication and checkpoint boundaries. Verify restart catch-up and archive watermark advancement after materialization. |
| WAL archive | Keep archiving native WAL ranges. Before catalog rollout, verify sealing and staging run after redo and never publish a cut that omits a committed frame. |
| Backup | Keep the native WAL cut. Capture after producers for that cut have completed, and write a backup manifest that either includes appropriate log state or can be opened without the bit because the cut is materialized. Verify, restore and quarantine need compatible admission. |
| Read-only | Needs a clean materialized cut or coordinated read-only recovery. It must never serve a crashed cut with missing shared frames. |

Expiry uses the ordinary whole-chunk mutation path and shares its durability decision on a marked writer.

## Remeasurement

After default enablement, use the same persistent filesystem, geometry, pipeline depth and failpoint build setting for both builds. On Linux, point `TMPDIR` at an existing directory on the test device. Run the measured workload and its single-writer control on both builds.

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

Record before and after requests/s, p50, p99, completed writes, WAL batch flushes and device cache flushes when available. Assess the sharing target using `system.engine_wal_changed_writes_per_sync`, which counts mutations covered by completed batch durability operations and counts each shared group with an ordinary write once. The 16-client target is at least four changed writes per sync on average, at least twice the baseline requests/s and p99 no worse than baseline. Compare the single-writer latency separately. Add sharing and p99 gates to the budget when the server exercises the log.
