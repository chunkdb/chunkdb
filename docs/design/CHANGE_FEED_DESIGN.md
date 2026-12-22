# Change-feed ordering and retention
The supported protocol is in [change feed](../CHANGE_FEED.md) and [protocol 3](../PROTOCOL.md); archive bytes are in [storage](../storage-format/feed-archives.md).

## Producer ordering

A table keeps a stable per-thread producer registry even without subscribers, also used by backup.
A writer publishes its lower revision bound before taking a revision and retains it until the outcome is settled. Captured ordinary relaxed writes queue the change and release the bound once the data, revision, indexes and transaction history are published in memory, before postcommit checkpoint work. A threshold WAL append that can still reject the current write takes place before this commit point. Transactions can hold their bound through postcommit outcome handling.
The sender samples clock and bounds using the sequentially consistent pairing and emits only below the completed watermark.
Raw WAL frames and replaced state enter per-thread queues; the sender merges them in revision order, decodes once and publishes bounded retained entries.
A transaction's frames are merged into one typed change and area filtering preserves its single revision.
Feed recreation cannot invalidate producers still owned by the store.

## Transport and buffering

After WATCH admission, the socket/TLS session moves from its worker to feed I/O.
Wakeup channels signal new changes, durable frontiers and shutdown; output does not hold request workers.
Retained changes use the table budget; queued output uses per-watch shares of it plus one table pool of the same size for slot frames above a share.
Ordinary overflow requests resync; slot overflow catches up from archives, while an event larger than the table budget ends the watch.
A slot frame whose bytes and receipt exceed its watch share waits until that watch has no unsent output, then queues in arrival order for a separate table pool bounded by the table budget.
A watch waiting for anything but its turn, such as its own ACKs, leaves that queue and joins at the back when it needs the pool again.
Schema frames queue like changes; progress and resync frames are a few bytes and never queue, and above a share they use the pool whenever their watch has no unsent output and the pool has room.
Those can delay a queued head only while slow readers hold them at shares under about 180 bytes.
A frame that fits the share alone waits for ACKs instead when receipts fill it.
Its connection closes, releasing its charges at once, when no byte of its queued output is written for the client I/O timeout; TLS writes one record per call, so every completed call is progress.
A watch waiting for the pool sends no progress, and reads no ACK while more than its share of a pool frame is unsent.
Only the catch-up worker charges either counter; while waiting, only frames within a share and the head of the pool queue keep their encoded form.
Within-share slot output and receipts use another table counter bounded by the budget, so a pending large frame never delays them.
For a non-member slot without CHUNKS or ACK TIMEOUT, the catch-up worker coalesces empty-queue wakes until the end of its bounded turn, or until it attempts a WAL read or waits for a table lease. Member, CHUNKS and ACK TIMEOUT queues wake I/O immediately when the first push is ready. The socket thread takes a batch under one queue lock and combines its ACK, queue-space and byte-credit notifications in one worker signal per socket turn. A socket turn writes up to 64 KiB for a slot. Plain POSIX sockets scatter up to 256 frames, limited by the platform's scatter-vector count. Winsock and TLS take up to 64 frames, and TLS makes at most 64 record writes. A partial write leaves the suffix registered for writing and advances the ACK bound only through complete eligible frames. CHUNKS retains its lag-driven merge.
Write captures evict the oldest retained changes before they are refused, so only readers below the evicted floor resync.
An admitted frame remains valid when output shares change, and teardown releases ownership before rewatch.

## Durable history

Activation drains table work and syncs an exact pre-slot baseline before persisting its initial frontier.
Checkpoint durably links the old base image, publishes the new live image and archives the complete WAL instead of deleting it.
Catch-up replays archive/live prefixes through the durable frontier and follows rollback decisions, merging transaction frames and historical schemas.
Replay orders ready WAL cursors by revision and then by cursor order, so a transaction still merges its chunks in the same order. On the retained block-row path, it skips value decoding when presence, fixed fields and variable storage prove the row is equal.
Two archive-opening threads take discovery requests in request order and wake the catch-up worker when a reader is ready. A shared request carries the table and the earliest participating start position. Earlier watches can lower the requested start before the first WAL decode when all previously admitted positions remain within 64 revisions of that start. If discovery already captured a later start, the worker recaptures the expanded range before using that reader. Discovery captures and pins a durable prefix without holding a watch claim. Cursor generation matching during capture uses an index keyed by chunk and first revision.
The catch-up worker checks each watch's claim and durable frontier, then serves its position from a table replay pass. Each pass decodes WAL frames once, keeps complete revisions in order and shares the unfiltered change and its encoding. Watches apply their own area, column, channel and partition filters before admitting output with their own credits. A watch may join within the retained window or up to 64 revision numbers ahead of the decoded frontier, using the starting position while discovery is pending. The same bound applies when switching to a peer. A farther watch can open from its own cursor, where the reader may still reconstruct earlier state from overlapping WAL segments.
The decoded windows on a table admit entries within the greater of `feed_buffer_bytes` and 256 KiB of credit. When an append needs room, the worker can hold one additional decoded revision within that same size limit. It offers the retained entries to ready watches in bounded turns. The eviction then frees room for the staged revision and reclaims up to 64 oldest records while the prior window exceeds half the limit, so subsequent appends can share a decode turn. A watch that blocks on credit can keep its pending projection. When its cursor falls below the window, it can start another pass at its last processed position.
A CHUNKS watch can require a new pass for a prefix captured before chunk forms were requested. Shared capture checks form size before encoding. If a revision's full representation exceeds the capture or window budget, the watch rereads it with its own filters applied during decoding. Consecutive rereads reuse the projection reader through its captured frontier.
When a slot watch finishes, the catch-up worker releases its claim and hands its live subscription to the archive-opening threads for destruction. Those threads wait for any active discovery on that table before taking exclusive admission for subscription cleanup. A disconnect can finish while discovery still holds a table lease.
A replay pass releases its retention pin after its last WAL read. A separate cache keeps chunk generations, offsets and reconstructed states when the pass extends to a later durable frontier, including when a chunk has no changes in a pass. A cache hit resumes the same generation at its saved offset. All slot watches on a table share a separate allowance of one feed buffer for cached states. When a state cannot obtain credit, replay reconstructs that generation when needed.
A catch-up turn budgets 64 steps and 64 WAL frames, with a 250 µs deadline checked between pre-start frames, every eight steps and after a ready prefix. Each change in the prefix counts as a step, so one admission can exceed the step limit before the worker yields. A budget stop explicitly requeues the watch, even if it scanned only frames at or before its start and has no output. Ready watches are served in turn before a yield resumes. Each chunk can reconstruct its earlier frames using one open handle within its turn. A delivered revision is read as a unit across its WAL frames. A filesystem read or an individual revision can exceed the deadline.
For a captured live WAL, the reader can use the live name when its generation's base descriptor is absent before and after opening. Checkpoint publishes that descriptor before moving the old WAL. A reader still resolves an archive when the descriptor exists or the live name disappears, and the retention pin keeps the old archive available.
Immutable archive truncation and damage in a completed live prefix are errors; ordinary torn crash tails are excluded during validation.
A watch driving a shared reader that fails before reaching the watch's cursor captures a new pass from its own position. That capture can skip older sealed files. Damage found by the new pass remains an error for that watch.
Boundary publication tokens prevent delayed catch-up seeding from replacing newer chunk observations.
Readers pin retention through store reopen; files permit delete sharing on Windows.
Frontier passes capture completed producer state, sync files outside chunk locks and persist only that captured revision.
ACK positions are bounded by fully sent events and combined per table; only persisted positions release archives.
Retention loss is recorded durably before history is released.

## Internal C++ surface

Table subscriptions return typed change, schema, resync and end entries.
Archive readers capture a durable frontier, return changes after their input position and then finish; they never repair files.
Slot/reader creation uses exclusive table admission, so callers release an ordinary table lease first.
These C++ interfaces are internal and are outside the public compatibility promise.

## Acknowledgement persistence

Eligible ACKs share a table batch persisted at most every 100 ms.
Delivery turns stage each new accepted position once. When the records lock is busy, the watch keeps its accepted position for the next turn or periodic sweep. The table's frontier worker persists the periodic batch and handles retention. The ACK check deadline survives worker restarts. A definite failure before replacement starts a one-second retry window for pending ACKs and defers loss decisions for affected slots. Further failures and worker restarts leave that deadline in effect. The first worker pass at or after the deadline fences the store if the deferred ACKs are still unresolved. Ambiguous publication fences the store immediately. Reclamation uses saved positions throughout.
UNWATCH persists its own eligible ACK before replying, syncing its position first when necessary.
An already admitted change remains deliverable after a later limit reduction.
New admission waits until charged output fits the current table budget.

## Slot delivery cost

An unfiltered change requires one delivery per slot. The live sender decodes and encodes its retained entry once. Each slot checks its claim and frontier through a table lease, and its slot record lookup takes `O(log S)` comparisons for `S` slots using an in-memory name index. A short status lock covers that lookup and the in-memory publication of persisted records and their index. The ACK and retention lock covers filesystem work. A frontier pass runs on the table worker, syncs the captured prefix and persists the frontier. A full pass flushes pending WAL batches. Native `fsync-wal` writer tables default to 5 ms between passes. Other tables default to 100 ms. At the default interval, both native and shared-log `fsync-wal` writers skip the resident batch walk on periodic passes after the first sync. The shared-log worker still syncs outstanding native files and directories. An explicit `--slot-sync-ms` uses full passes at the given interval. Retention may scan the slot records and archived segments. A socket push performs no WAL sync.

A turn can admit a ready prefix for an unfiltered, non-member slot without ACK TIMEOUT under one status check, one output-queue lock and one table credit charge. The prefix can follow an individual step that clears a pending frame or joins a replay window. The live path takes one ring lock for up to 64 encoded changes. The archive path takes up to 256 already decoded changes within the available output credit. Both paths limit the prefix to 64 KiB and the watch's current schema. The output queue reuses a circular buffer of frame descriptors and leaves the queued suffix in place on a partial pull. Each frame retains its revision, and a shortfall in credit leaves later revisions at their source. Schema transitions, projections, receipt deadlines, excess credit and further WAL reads use the individual delivery path.

A replay pass below the live ring opens one reader through a captured durable frontier. Opening can seed cold WAL boundaries and list archive segments. The merge heap costs `O(log C)` per advancing cursor among `C` WAL segments. Once a watch finds its position in the decoded window, its next entry is indexed directly. Cache misses can replay earlier frames to reconstruct each chunk's state.

### Catch-up measurements

The Release Linux run of `0ee0da2c` on the Ryzen 5 4600H took 0.27 s for one slot, 4.26–4.32 s for 10 slots and 44.1–44.4 s for 100 slots after the last write. Writes ran at 41,371–48,554 requests/s. The 100-slot CPU run delivered about 9.16 million changes and 1.21 GB. The readers used 80.6 CPU seconds over 47.5 s, or about 8.8 µs of reader CPU per change. The 15.2 process CPU seconds in that run cover the 2.31 s write window. Spawn mode runs the server and benchmark clients in the same process, so that sample does not give server CPU during catch-up. A single delivery thread can saturate even with spare cores.

With periodic ACK persistence off the ready-delivery path, `9a15185b` took 1.90–1.91 s for 10 slots and 21.14–21.15 s for 100 slots. The 10-slot report shows no archive transition. The 100-slot report logs archive replay with a durable cut of 72,176 and readers near revision 2,600–2,900. Both live and replay delivery at that revision ran the full claim lookup, queue admission and credit charge for each ready change on one catch-up worker.

With ready-prefix admission, `2b1c0570` took 0.21 s for 10 slots and 10.2–12.7 s for 100 slots on the same Release Linux workload. The preceding main revision before #446 took 236–242 s for 100 slots. Ten ordinary watches reached the frontier in about 1.1 s in the corresponding workload. In the 12.65 s slot run, 100 slots received 9,156,400 changes and 1.21 GB. The logs show 66 watches switching to archive replay through the same initial durable cut of 86,754. The saved timing runs lacked the drain counters and process CPU during drain.

| Stage | What the baseline establishes | Per-slot diagnostic |
| --- | --- | --- |
| Byte credit and ACKs | This workload omits ACK TIMEOUT. Socket writes return output credit as bytes are sent, and ACKs do not gate credit in this configuration. The old delivery loop still acquired the records lock between pushes and when staging ACKs, sharing it with record persistence and retention. | `status_ns`, `ack_stage_deferred`, `credit_wait_ns`, `acks`, `client_ack_ns` |
| Durable frontier and replay | The 100-slot run captured a durable frontier at revision 72,598 while readers were at roughly 2,000. That already-durable backlog can replay without waiting for the next sync tick. | `durable_wait_ns`, `discovery_wait_ns`, `archive_scan_ns`, `window_wait_ns` |
| Turns and timers | The worker checks the 64-step limit after each admission, including a ready prefix of up to 64 live or 256 archived changes and 64 KiB. `turn_step_limit` therefore counts turns that reach or exceed 64 steps. The 64-WAL-frame and 250 µs limits also yield to other ready watches. The worker immediately requeues a yielded watch. Its 100 ms sweep is used when work has no earlier wake, and a progress deadline schedules a progress push. | `admissions` per `turns`, `turn_step_limit`, `turn_time_limit`, `replay_limit`, `runnable_ns`, `progress_wait_ns` |
| Socket and reader | The baseline reported byte totals, with no write batch sizes, would-block counts or reader readiness times. The socket takes ordered batches and can write several pushes with one syscall. | `offered_frames` per `writes`, `socket_wakes`, `write_blocked`, `client_readiness_ns`, `client_read_parse_ns` |

With `--system-stats --watch-delivery measure`, spawned runs emit server counters per slot and their changes since the writes ended with a `drain_` prefix. The wait times cover gaps between turns, attributed to the previous turn's stop condition. Runnable time is the gap after yielding with more work. A gap includes scheduling time, and activity can overlap across watches. Archive scan, claim/status and reader read/parse times include time spent inside those calls. Client counters cover the watch through UNWATCH. With `--report-cpu`, `watch_drain_process_s` covers from worker join through reaching the watch frontier and includes both server and clients in spawn mode. The elapsed-time baselines above used the timing command without these diagnostics.

The timing command used `default:100:slots` for 100 slots, `default:10:slots` for 10 slots and `default:10` for 10 ordinary watches.

```sh
chunkdb_server_bench --server-mode spawn --tests set --durability-mode relaxed \
  --clients 4 --server-workers 4 --pipeline 1 --requests 100000 \
  --watch default:100:slots --watch-delivery measure
```

The instrumented form reports `drain_turn_ns`, `drain_status_ns`, `drain_runnable_ns` and `drain_ready_batches` alongside the live and archive change counts.

```sh
chunkdb_server_bench --server-mode spawn --tests set --durability-mode relaxed \
  --clients 4 --server-workers 4 --pipeline 1 --requests 100000 \
  --watch default:100:slots --watch-delivery measure --report-cpu --system-stats
```
