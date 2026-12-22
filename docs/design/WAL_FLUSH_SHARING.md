# Shared durability log

Issue [#430](https://github.com/chunkdb/chunkdb/issues/430) recorded three `world` runs at `f1bdea20` on Linux/ext4 and a SATA SSD with write-back caching. With 16 connections and pipeline depth 1, throughput was 7,425–7,516 requests/s, p50 was 2.29–2.30 ms and p99 was 5.61–5.68 ms. Each run completed 3,784 `SET BLOCK` and 96 `SET CHUNK` requests and flushed 3,591–3,603 WAL batches (about 1.08 write requests per batch flush). The device reported 1,083–1,100 cache flushes in about 0.67 s. The same relaxed workload reached 122,469–124,170 requests/s.

Every regular chunk has its own WAL. Before shared durability, both synced modes synced that file on each changed ordinary write, even with other chunks ready to commit. The per-chunk batching threshold applies to relaxed writes. The stream pool limits open files and does not combine their durability operations. The benchmark's request count includes no-ops. Device cache flushes are a separate measurement. [Ordinary writes](../../src/block_ops.cpp) · [WAL append](../../src/wal_writer.cpp) · [Stream pool](../../src/wal_stream_pool.cpp)

## Scope and rollout

One log belongs to one table data directory and its epoch. Table incompat bit `0x10000`, `shared_durability_log`, owns the format. Eligible new `fsync-wal` tables use shared durability by default. Use `--no-shared-durability-log` to select native WAL for new tables, or ENABLE FEATURE to activate shared durability on existing eligible tables under the feature journal. A marked writer uses the log in both `fsync-wal` and `fsync-checkpoint`, which have the same per-write durability rule. Relaxed, follower, archive and multiple-process writers refuse marked tables. [Feature activation](../reference/tables/feature-activation.md)

## Format

The table-local `.chunkdb.durability/` directory starts with `segment-0000000000000001`. The 40-byte `CKDL` header checks the table epoch, dimensions, segment number and format version. Version 2 segments grow as groups append. For tables without a disk quota, creation writes a version 3 header and zero fills the segment through the configured target, 16 MiB by default, then syncs the file and publishes the directory entry durably. Complete groups overwrite the reservation from the logical end. Segments can still grow when a group extends past the reservation. Recovery checks required segment identities and rejects unexpected entries. Version 2 readers reject version 3 headers. Materialized directory backups keep their version 2 header-only segment.

A group starts with a checked `CKDG` header containing its start and record-byte extent. It ends with a checked `CKDE` footer binding the start and the CRC32 of the group header and record bytes. A single file sync covers the entire envelope. A later checked group boundary after damaged bytes is an interior error. Otherwise an incomplete final group is discarded in full, even if the device preserved its length and later bytes.

Each record starts with a 44-byte header. It contains magic `CKDR`, three signed i64 chunk coordinates (z = 0 in 2D), u64 WAL boundary, u32 payload length and CRC32 over the first 40 bytes. A nonzero length encodes a single complete marked ordinary WAL frame and is followed by that frame. The group CRC covers the payload. Boundary zero says to create or check the WAL header before the first frame. Other boundaries are offsets from byte zero of the chunk WAL and must be at or after its header. A zero length and zero boundary encode coverage of earlier records for that chunk and carry no payload. All integers are little-endian.

## Group commit

Under the chunk lock, mark the staged ordinary frame with feature-owned flag `0x2`, prepare feed-prefix state, append the marked ordinary frame to its chunk WAL and record the unsynced file and, when created, its directory. The writer submits the frame bytes and pre-append boundary to the shared log. One submitter becomes leader and detaches the waiting list. It writes the detached list in order and syncs once using the existing durability I/O. The queue lock is released during writes and sync. A submitter retains its borrowed bytes and waits for its own list to complete. Arrivals during the sync join the next list. The uncontended writer takes leadership immediately. There is no timer.

The detached and pending lists use separate wait queues. On success the leader wakes the completed list and one writer to lead the pending list. If rotation is waiting, it gets the next turn and hands leadership back when writers can proceed. A writer checks its own completion under the queue lock, so the wait queue can serve another group even while earlier writers are returning.

Success makes every record in the list durable before its writer publishes the mutation and replies. A log write or sync failure fences the table, rejects outstanding submissions and attempts to remove the failed list from the log. The ordinary WAL append repair also attempts a durable rollback of each rejected chunk tail. A failed shared rollback leaves the outcome unknown only for submissions whose records may have reached the log. Submissions whose records were never attempted retain the original definite failure after native rollback. A process crash can leave a valid durable record before its reply is sent. Recovery uses surviving records and cannot determine which replies a client received.

## Recovery and checkpoint coverage

Writer recovery scans the log after opening the snapshot recovery generation, before intent recovery or native replay. It checks the segment owner and complete group envelopes before indexing records. A checked scan can leave an all-zero reservation after the last group in the active segment. Recovery truncates and syncs an interrupted terminal group as a unit. A complete surviving group is recoverable even when its client did not receive a reply. Before the table accepts new appends, recovery syncs the accepted log prefix, including complete groups that may have survived in the system cache.

The recovery plan merges native and logged ranges per WAL. Each recorded frame after the latest coverage must land on a frame boundary in the merged image. A different intact native frame at that boundary is damage. A complete marked native frame beyond checkpoint coverage and the applicable settled frontier requires a matching log record. Recovery removes an unmatched marked tail, including when the native file fully survived. Later checked native frames after an unmatched marked frame are damage. Reconciliation admits native-only prefixes by syncing them or by relying on existing checkpoint coverage. A header-only prefix is reconstructible. This ensures that a later acknowledged append cannot depend on an unsynced orphaned frame.

The same checked virtual WAL is available to offline verification without changes to either file. A cached frame can still match the log after a failed writeback. Before advancing the cut, the writer rewrites all uncovered frames and, if redo starts at the first frame, the WAL header. It holds the sync descriptor open throughout in-place repair of a single-link WAL and uses one bounded streaming replacement for a linked file. The replacement closes its own reader before publication. Recovery syncs the file and required directories before it can use a repaired native prefix. A failure can leave a partial in-place repair, which the retained group bytes can repair again. Checked rollback intents bound how much native data recovery validates and leave their rejected suffixes to normal intent recovery.

Checkpoint coverage prevents replay into a new WAL that reused the old file's offsets. With the chunk lock held, the checkpoint syncs the WAL and its directory entries, then appends and syncs a coverage record, before reaching the existing checkpoint or collection publication. The old WAL is durable until normal checkpoint publication makes its replacement authoritative. A failed coverage sync prevents checkpoint publication. Once the WAL is removed, failure to confirm its directory entry change fences the shared writer. On first use after restart or feature activation, the writer syncs an existing WAL directory before caching it, even if recovery found no WAL for the checkpointed chunk. Conditional writes and transactions already establish a durable WAL prefix under the corresponding chunk lock and preserve it.

## Settled recovery prefix

A checked `settled` record binds a segment position and an inclusive table revision frontier to the table epoch. Writer recovery reads only groups after that cut. The last group's envelope at the cut is checked by position. Startup advances the cut only after surviving groups, their native WALs and directory entries are durable and native intent recovery has completed. Revisions from this settled prefix remain admissible in native WALs after the log scan moves forward.

Clean shutdown can advance the cut after its existing WAL barrier. The record names the expected even snapshot generation, which is published last. A writer checks that certificate against the previous durable snapshot generation before admitting writes and can skip the shared WAL inventory pass when the certificate covers the segment end. The writer's existing durable odd snapshot publication prevents a crash in the next session from being mistaken for a clean close.

A crash can leave a tentative native frame with no log record at all. Crash recovery still walks native WALs to find such tails. The remaining work is one full native-WAL inspection plus one shared-log suffix scan, with comparisons and repair bounded by the surviving suffix's logged ranges. Only WALs with repairs or newly admitted, previously uncertified frames require recovery syncs. Clean opens avoid the extra shared WAL scan and native syncs. The table's existing coordinate-index admission and replay still run. Offline verification reads the retained history as well as the current native view.

## Reclamation

At the configured logical target, the maintenance worker writes and syncs the private successor while groups, explicit WAL barriers and slot durability passes can continue on the old segment. It then retakes the barrier lock, checks the active segment, waits for the current group, publishes the successor, strips any unused padding from the sealed segment and publishes an updated `settled` record naming the successor. The next group can proceed once publication is durable. Only one sealed segment can await retirement. The worker samples the table revision after sealing, waits for producers through it and drains the table with the native WAL barrier. The unsynced set and checkpoint publication rules cover the correct WAL generation and its directory entries. The worker records the retirement cut before unlinking, then syncs the segment directory. Recovery tolerates retired files surviving and refuses holes through the recorded active segment. Writer open removes a checked unpublished successor and abandoned segment temporary files and syncs the directory.

The recursive disk sampler and table totals include segment bytes, including the reservation. Tables with `max_disk_bytes` prepare header-only segments. Activation failures with a confirmed absent decision discard empty preparations. Exclusive writer open cleans up any abandoned preparations on unmarked tables after catalog recovery. A table at its sampled quota requests rotation of a nonempty segment below the usual target. If writing or finishing the private padding reports `ENOSPC` or `EDQUOT`, rotation retries once with a header-only successor so retirement can free the old segment. Other preparation errors leave the table on the current segment. The crash suite interrupts initial and successor padding, cut publication, native durability and the unlink sequence. See [Shared durability log format](../storage-format/shared-durability-log.md) for the record layout and exact recovery rules.

## Other paths

| Path | Current rule and follow-up |
| --- | --- |
| Conditional chunk writes | Append and sync one native frame after a durable WAL boundary. The boundary sync must cover preceding shared-log writes for the chunk. Preserve shared-log frames when a rejected frame is cut. |
| Explicit transactions | Keep their native WAL syncs and decisions. Rollback preserves the durable prefix. Recovery restores shared frames before resolving native intents. |
| Commit groups | Keep their own journal and native WAL certificates. Any owner recovery that scans member WALs before table open must first reconcile shared-log records. |
| Slots | Keep using materialized per-chunk WAL bytes and the existing publication and checkpoint boundaries. Verify restart catch-up and archive watermark advancement after materialization. |
| WAL archive | Refuses marked tables because its seals carry only native WAL ranges. Managed replication genesis also requires native WAL tables. |
| Backup | Waits for cut producers and pins the native cut under maintenance and chunk admission. BACKUP TO syncs the copied native files and directories before installing the empty segment and settled record. Restore rebinds both files to the new epoch. BACKUP STREAM copies the cut as native WAL and keeps the existing inventory. Offline quarantine still refuses marked tables. |
| Read-only | Uses the live snapshot bracket through the shared sync. A stopped writer needs a matching clean-close certificate before its native files can be read. |

Expiry uses the ordinary whole-chunk mutation path and shares its durability decision on a marked writer.

## Measured regression

Release builds at `9f27d575` (native) and `e9cfa0b0` (shared) ran on a Ryzen 5 4600H with a SATA SSD, write-back caching and ext4 on Linux. Each side ran three alternating runs at pipeline depth one, with 20,000 requests per scenario, a 2048-block keyspace per axis and the same number of server workers as clients. Each cell shows the median across runs as native → shared.

| Clients | Scenario | Requests/s | p50 ms | p99 ms | Changed writes per engine sync | Device flush count | Device flush seconds |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 16 | world | 7,620 → 6,702 | 2.307 → 2.607 | 5.221 → 6.006 | 1.00 → 7.02 | 4,160 → 4,126 | 2.105 → 2.003 |
| 16 | canvas | 6,250 → 5,792 | 2.488 → 2.728 | 4.534 → 4.816 | 1.00 → 7.97 | 4,741 → 4,740 | 2.495 → 2.221 |
| 16 | simulation | 12,068 → 10,294 | 0.633 → 0.466 | 3.931 → 4.421 | 1.00 → 7.96 | 2,518 → 2,528 | 1.288 → 1.163 |
| 1 | canvas | 746 → 337 | 1.285 → 1.298 | 2.523 → 3.182 | 1.00 → 1.00 | 37,851 → 37,927 | 18.432 → 48.977 |

The 16-client world ratios were 0.728, 0.877 and 0.909. The paired median was 0.877 and the upper bootstrap bound for these three pairs was about 0.909, below the 0.95 regression threshold. The four-writes-per-sync target passes. The 2× throughput and p99 targets fail. Single-client shared canvas rates ranged from 147 to 378 requests/s. Process-attributed write bytes for that case increased from a median of 74.3 MiB to 130.9 MiB, while device write sectors rose from 635,200 to 985,984. At 16 clients the measured device sectors fell in all three scenarios. Those counters include filesystem and checkpoint I/O and do not isolate WAL frame bytes.

Native syncs for different chunk files can overlap. Their much higher engine sync count with a similar number of device flushes is consistent with ext4 and the device coalescing concurrent work. The shared leader serializes appending and syncing a group, and a writer arriving during its sync waits for the next group to start. Each shared write also copies its frame into both files, so a full chunk image contributes its payload twice to the logical appends. The single-client canvas runs have no ordinary-write batching benefit and show the extra write traffic alongside a large increase in device flush time. The device totals and thread off-CPU counters cannot isolate time in the engine sync call, group append or queue. [Chunk WAL path](../../src/wal_writer.cpp) · [Shared leader path](../../src/shared_durability_log.cpp)

## Zero-filled segment experiment

The ext4 hypothesis is that `fdatasync` after extending a file can wait for the journal to commit metadata for the new blocks or file length. Overwriting already written blocks may avoid that work. The experiment writes and syncs zeros before publishing each new shared segment so that groups within the reservation change neither the file length nor unwritten extents. Each group still gets its own sync before acknowledgement. Native WAL growth and the shared path's second frame copy are held constant for this comparison.

At `438c7fcb`, the same Release build ran native WAL and shared WAL with 64 MiB reservations on a Ryzen 5 4600H with a write-back SATA SSD and ext4. Each scenario used 20,000 requests at pipeline depth one. The results below give the reported ranges as native → shared.

| Clients | Scenario | Requests/s | p50 ms |
| --- | --- | --- | --- |
| 16 | world | 7,125–7,399 → 13,887–14,465 | 2.33–2.35 → 1.21 |
| 16 | canvas | 5,949–6,081 → 12,123–12,486 | |
| 16 | simulation | 11,574–12,037 → 22,746–22,849 | |
| 1 | world | 922–936 → 1,829–1,859 | 1.22–1.24 → 0.61 |

Shared world at 16 clients grouped about 7.0 writes per sync. In the reported native world range, mean sync service time was 2.40–2.50 ms, compared with 0.61–0.63 ms for shared. The corresponding p99 ranges were 5.48–6.06 ms and 2.74–2.79 ms. One additional native world sample was 2,213 requests/s with a p99 of 397.83 ms and is outside the reported range. The shared world measurement wrote about 1.67 MB of redo per timed run, below the rotation threshold.

### 16 MiB segments with rotation

At `84e110c0`, the Release build ran `world` in `fsync-wal` mode with a keyspace of 2,048, 16 clients and 400,000 requests per run. Each path ran three times on a Ryzen 5 4600H with a SATA SSD with write-back caching and ext4. The runs selected the WAL paths explicitly with `--shared-durability-log` and `--no-shared-durability-log`.

| WAL path | Requests/s | p50 ms | p99 ms | Requests ≥100 ms | Machine iowait s |
| --- | --- | --- | --- | --- | --- |
| Shared, 16 MiB | 13,980–14,556 | 1.21–1.22 | 3.37–3.38 | 0 in each run | 26.8–28.0 |
| Native | 2,569, 2,569, 7,883 | 2.37–2.38 | 296.8, 263.9, 5.0 | 4,194 and 4,310 in two runs | 128–427 |

Each shared run rotated twice, grouped 7.62–7.63 writes per sync and completed 52–53 checkpoints. Shared throughput was 1.77–1.85× the fastest native run. The other two native runs had p99 latencies above 260 ms. A run at this revision without either WAL path flag reported 1.0 writes per sync and zero shared rotations because spawn mode overrode the server default with native WAL. Spawn mode now inherits the catalog default when neither flag is supplied.

Use the command below to compare 8 MiB and 16 MiB with a same-binary native control on the same filesystem and device. Start at one million requests and increase the count if either shared case records fewer than three successful rotations during the measured window. Use fresh benchmark tables and alternate the order across seeds. Record requests/s, p50, p99 and writes per sync. Run with timing for the sync, append, queue and rotation counters, and with timing off for the throughput comparison.

```sh
wal_world() {
  bench_dir=$1 bench_path=$2 bench_seed=$3 bench_requests=$4
  shift 4
  "$bench_dir/chunkdb_server_bench" --server-mode spawn --tests world --keyspace 2048 \
    --clients 16 --server-workers 16 --pipeline 1 --durability-mode fsync-wal \
    "$bench_path" --requests "$bench_requests" --seed "$bench_seed" --system-stats --output json "$@"
}
wal_world AFTER_BUILD_DIR --no-shared-durability-log 1337 1000000 --wal-durability-timing
wal_world AFTER_BUILD_DIR --shared-durability-log 1337 1000000 --shared-durability-segment-bytes 8388608 --wal-durability-timing
wal_world AFTER_BUILD_DIR --shared-durability-log 1337 1000000 --shared-durability-segment-bytes 16777216 --wal-durability-timing
```

The head-to-head 8 MiB and 16 MiB comparison remains pending. Use `system.engine_wal_shared_rotations` to check rotation coverage. Build `d1dfd5da` for a separate growing-shared comparison if needed.


## Remeasurement

Use benchmark binaries that report `wal_durability_path` and accept both creation flags. Use the same persistent filesystem, geometry, pipeline depth and failpoint build setting for both sides. On Linux, point `TMPDIR` at an existing directory on the test device. Keep the drive's cache and flush settings the same across runs.

The 2× target measures the benefit of saving durability syncs on the test device. A drive with cheap flushes can deliver a smaller throughput gain even when the same number of writes share a sync. Calibrate on the intended device with an alternating same-binary native WAL control, then use that binary on both sides of the native-vs-shared comparison to isolate the effect of the log. Compare the 16-connection result with a single-connection run on each durability path. Record requests/s, p50, p99, changed writes per sync and device flush counts and times when available. Use the measured variation and flush cost to interpret whether the device can demonstrate the fixed 2× target.

To isolate the original counter cost, compare the raw workload from `f1bdea20` and `5fdbb4e9` under the same conditions with the flags those builds support. The pre-counter build cannot supply the WAL counters required by the paired profile. To isolate the cost of the opt-in timing counters, repeat with timing off and on using the same build and durability path.

```sh
for writers in 16 1; do
  BEFORE_BUILD_DIR/chunkdb_server_bench --server-mode spawn --tests world,canvas,simulation --keyspace 2048 \
    --clients "$writers" --server-workers "$writers" --pipeline 1 --durability-mode fsync-wal \
    --no-shared-durability-log --requests 20000 --system-stats --output json
  AFTER_BUILD_DIR/chunkdb_server_bench --server-mode spawn --tests world,canvas,simulation --keyspace 2048 \
    --clients "$writers" --server-workers "$writers" --pipeline 1 --durability-mode fsync-wal \
    --shared-durability-log --requests 20000 --system-stats --output json
done
```

Alternate the order across pairs. Repeat with `--wal-durability-timing` on both sides to collect engine timing separately from throughput. Divide `engine_wal_durability_sync_s` by `engine_wal_durability_sync_calls` for mean successful sync service time. Native time includes the required directory sync for a new WAL. For shared writes, divide `engine_wal_shared_group_writes` and `engine_wal_shared_group_append_s` by `engine_wal_shared_groups` to get mean group size and append time. Divide `engine_wal_shared_queue_wait_s` by `engine_wal_shared_group_writes` for mean time from linking a request until its group is detached. Queue wait excludes mutex acquisition and the request's own group append and sync. The byte counters distinguish shared-log bytes, including framing, from ordinary frame bytes copied into native WALs. The growing-segment runs under Measured regression predate these engine timing counters.

Use `fsync-wal-world` for the 5,000-request world profile and fixed targets. Each raw result needs positive `system.engine_wal_batch_flushes`, `system.engine_wal_batch_synced_updates` and `system.engine_wal_batch_syncs`. The same-binary control uses native WAL on both sides. The source comparison checks the following targets in addition to the paired throughput check.

- Every before run reports `native-wal` and every after run reports `shared-durability-log`.
- The after median has at least four changed writes per counted sync.
- The median paired after/before requests/s ratio is at least two.
- The after median p99 is at most the before median p99.

```sh
AFTER_BUILD_DIR/chunkdb_budget_compare BEFORE_BUILD_DIR BEFORE_BUILD_DIR \
  --profiles fsync-wal-world --noise-floor --window-id WINDOW \
  --markdown noise.md --json noise.json
AFTER_BUILD_DIR/chunkdb_budget_compare BEFORE_BUILD_DIR AFTER_BUILD_DIR \
  --profiles fsync-wal-world --noise-reference noise.json --window-id WINDOW \
  --markdown wal-budget.md --json wal-budget.json
```

Use `fsync-wal-world-shared` for ongoing regressions. Its same-binary control and both compared builds must report `shared-durability-log`. The default 5% throughput budget uses the upper bound of the 95% paired-bootstrap median-ratio interval. The 2×, writes-per-sync and p99 targets apply to the native-vs-shared comparison only.

```sh
AFTER_BUILD_DIR/chunkdb_budget_compare BEFORE_BUILD_DIR BEFORE_BUILD_DIR \
  --profiles fsync-wal-world-shared --noise-floor --window-id WINDOW \
  --markdown shared-noise.md --json shared-noise.json
AFTER_BUILD_DIR/chunkdb_budget_compare BEFORE_BUILD_DIR AFTER_BUILD_DIR \
  --profiles fsync-wal-world-shared --noise-reference shared-noise.json --window-id WINDOW \
  --markdown shared-budget.md --json shared-budget.json
```

`system.engine_wal_changed_writes_per_sync` displays the sharing ratio. The comparator computes it from the unrounded counters and counts each shared group with an ordinary write once.
