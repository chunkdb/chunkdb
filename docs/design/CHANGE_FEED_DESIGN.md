# Change-feed ordering and retention
The supported protocol is in [change feed](../CHANGE_FEED.md) and [protocol 3](../PROTOCOL.md); archive bytes are in [storage](../storage-format/feed-archives.md).

## Producer ordering

A table keeps a stable per-thread producer registry even without subscribers, also used by backup.
A writer publishes its lower revision bound before taking a revision and retains it until completion, including postcommit transaction work.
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
The catch-up worker wakes the socket thread as soon as it fills an empty slot queue. Several ready pushes can share that wake while the worker fills the queue within the watch's share. Later table admission or WAL replay can wait while the socket sends queued pushes. A socket turn writes up to 64 KiB for a slot, with at most 64 frames in a plain scatter write or 64 TLS calls. A partial write leaves the suffix registered for writing and advances the ACK bound only through complete eligible frames. CHUNKS retains its lag-driven merge.
Write captures evict the oldest retained changes before they are refused, so only readers below the evicted floor resync.
An admitted frame remains valid when output shares change, and teardown releases ownership before rewatch.

## Durable history

Activation drains table work and syncs an exact pre-slot baseline before persisting its initial frontier.
Checkpoint durably links the old base image, publishes the new live image and archives the complete WAL instead of deleting it.
Catch-up replays archive/live prefixes through the durable frontier and follows rollback decisions, merging transaction frames and historical schemas.
Replay orders ready WAL cursors by revision and then by cursor order, so a transaction still merges its chunks in the same order. On the retained block-row path, it skips value decoding when presence, fixed fields and variable storage prove the row is equal.
Two archive-opening threads take discovery requests in request order and wake the catch-up worker when a reader is ready. Requests carry the table, slot name and start position without holding a watch claim. The reader pins its captured durable prefix during discovery. The catch-up worker checks the claim before using the opened reader. Cursor generation matching during capture uses an index keyed by chunk and first revision.
When a slot watch finishes, the catch-up worker releases its claim and hands its live subscription to the archive-opening threads for destruction. Those threads wait for any active discovery on that table before taking exclusive admission for subscription cleanup. A disconnect can finish while discovery still holds a table lease.
A replay pass releases its retention pin after its last WAL read. While the watch is below its live join point, a separate cache keeps chunk generations, their offsets and their reconstructed states across passes, including when a chunk has no changes in a pass. A cache hit resumes the same generation at its saved offset. All slot watches on a table share a separate allowance of one feed buffer for cached states. When a state cannot obtain credit, replay reconstructs that generation when needed.
A catch-up turn budgets 64 steps and 64 WAL frames, with a 250 µs deadline checked between pre-start frames and every eight other steps. A budget stop explicitly requeues the watch, even if it scanned only frames at or before its start and has no output. Ready watches are served in turn before a yield resumes. Each chunk can reconstruct its earlier frames using one open handle within its turn. A delivered revision is read as a unit across its WAL frames. A filesystem read or an individual revision can exceed the time target.
For a captured live WAL, the reader can use the live name when its generation's base descriptor is absent before and after opening. Checkpoint publishes that descriptor before moving the old WAL. A reader still resolves an archive when the descriptor exists or the live name disappears, and the retention pin keeps the old archive available.
Immutable archive truncation and damage in a completed live prefix are errors; ordinary torn crash tails are excluded during validation.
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
Delivery turns stage each new accepted position once. The table's frontier worker persists the periodic batch and handles its retention work. Its ACK deadline survives restart and an overdue pass runs before it waits again. If a periodic record write fails before replacement and the store remains writable, the batch stays pending and retention defers loss decisions for the affected slots while their ACKs are pending. Reclamation uses saved positions throughout. Ambiguous record publication fences the store and keeps the retained history.
UNWATCH persists its own eligible ACK before replying, syncing its position first when necessary.
An already admitted change remains deliverable after a later limit reduction.
New admission waits until charged output fits the current table budget.

## Slot delivery cost and measurement

On `a298ced2`, a slot queued one change at a time, plus its schema frame when needed. Every change ran through the catch-up worker, the slot queue lock and the socket thread. A plain write ordinarily carried one push despite the existing 64-frame `writev` or `WSASend` support. Taking a frame and freeing its bytes signaled the worker again. These signals can coalesce, but both threads scan their watch sets on a wake. TLS writes one frame in records of up to 16 KiB. Accepted ACKs have no reply. The benchmark sends an ACK when its buffered input runs dry, which can amount to one send per push when the server trickles them out.

With `S` slots on a table, an unfiltered change requires `S` deliveries. The live sender decodes and encodes its retained entry once. Each slot checks its claim and frontier through a table lease. The slot-record lookup was linear on `a298ced2` and now takes `O(log S)` comparisons using an in-memory name index. The index is built on open and replaced with the records on CREATE SLOT or DROP SLOT. Before batching, an unpersisted ACK could repeatedly stage a position, check whether the shared flush was due and reread the slot record between individual pushes. ACK persistence is still table-wide, with a 100 ms periodic interval and forced flushes for handoffs. A frontier pass runs on the table worker at `--slot-sync-ms` (100 ms by default). It flushes pending WAL batches, syncs the captured prefix and persists the frontier. Each pass scans loaded chunks and may perform retention work across the slots and archived segments. A socket push performs no WAL sync.

Once a watch leaves the live ring, it opens a reader at its cursor through one captured durable frontier. This may seed cold WAL boundaries, list segments, and replay earlier frames to reconstruct each chunk's before state. Before this change, each replayed revision scanned the cursor array twice, and each ordinary change decoded the before and after values for every present block. A live or uncached WAL frame also opened its file and issued up to three reads for its body and the next frame's fixed and complete headers. Live path resolution could list the archive directory on both sides of the open. Every lagging slot repeats that replay. The heap now costs `O(log C)` per advancing cursor among `C` WAL segments. Live prefixes without a rollover descriptor use exact path checks, and equal rows use a storage comparison. File reads and decoding of actual changes still occur independently for each replaying slot.

The issue #140 baseline recorded about 9.16 million changes for 100 slots in 430–473 seconds of catch-up, or about 19–21 thousand aggregate changes per second. The 10- and 100-slot logs show archive replay. The one-slot run was already about 55,000 revisions behind when writes finished. The benchmark reader sends ACKs asynchronously, so these timings do not include a required ACK reply per change.

In the paired runs of `9a730c67` against `a298ced2`, one slot drained in 0.22–0.24 s and ten in 4.02–4.20 s. At 100 slots, two runs timed out after a five-second gap without a push. The successful run took 7.69 s from the first archive-open log to the last. Each watch's old replay call reconstructed every preceding frame before returning its first push. The single catch-up worker could spend that time on one watch while every later watch waited, even with the frontier already persisted. In the two failed runs only 70 and 68 archive opens were logged before teardown. Slicing replay allows other watches to advance while earlier prefixes are still being reconstructed.

The ten-slot SET p99 rose from 230–270 µs to 492–540 µs, with p50 at 54–55 µs. The ten-slot runs on `9a730c67` recorded no archive fallback. The socket owner and catch-up worker run separately from the request workers. Larger delivery bursts can contend for CPU and share table state with writers, and periodic ACK persistence could acquire the checkpoint publication lock for retention. The run reports aggregate CPU and latency, so it cannot attribute the p99 increase to a particular lock or syscall. The socket byte cap, replay turn limit, and table-worker ACK persistence bound or remove those sources of delivery work. Recheck SET p99 alongside catch-up and timeout counts.

Save the block below as `measure-slots.sh`. Run `sh measure-slots.sh /path/to/baseline/chunkdb_server_bench a298ced2` and repeat with the patched Release binary and its revision. The script runs the matrix three times and puts benchmark JSON and server logs under `slot-delivery-results/<revision>`. Use the Linux 12-thread host from the baseline if available.

```sh
set -eu
bench=$1
revision=$2
results="slot-delivery-results/$revision"
mkdir -p "$results"
failures=0

measure() {
  sample=$1
  shift
  sample_status=0
  "$bench" --server-mode spawn --port 0 --tests set --durability-mode relaxed \
    --clients 4 --server-workers 4 --pipeline 1 --requests 100000 \
    --system-stats --report-cpu --output json "$@" > "$results/$sample.stdout" \
    2> "$results/$sample.stderr" || sample_status=$?
  printf '%s\n' "$sample_status" > "$results/$sample.status"
  sed -n '/^{"server_mode":/p' "$results/$sample.stdout" > "$results/$sample.json"
  sed '/^{"server_mode":/d' "$results/$sample.stdout" > "$results/$sample.server.log"
  if [ "$sample_status" -ne 0 ]; then
    failures=$((failures + 1))
    printf '%s exited %s\n' "$sample" "$sample_status" >> "$results/failures.log"
  fi
}

: > "$results/failures.log"
for run in 1 2 3; do
  measure "no-watch-$run"
  for watches in 1 10 100; do
    for mode in ordinary slots; do
      watch="default:$watches"
      if [ "$mode" = slots ]; then watch="$watch:slots"; fi
      measure "$mode-$watches-$run" --watch "$watch" --watch-delivery measure
    done
  done
done
if [ "$failures" -ne 0 ]; then
  printf '%s samples failed in %s\n' "$failures" "$results" >&2
  cat "$results/failures.log" >&2
  exit 1
fi
```

Compare maximum catch-up time across watches, lag on the last write reply, changes delivered, timeout counts from the failed samples, SET p99, writer throughput and reader CPU. Keep server logs with the results so archive fallback and slow frontier passes can be distinguished from socket delivery. An ordinary watch that resyncs no longer represents a fully delivered stream for that run.

The Linux runs on `9aa1d8ce` completed all three 100-slot samples in 234.6–238.2 s of catch-up, compared with 429–431 s on `a298ced2`. Ten slots took 4.03 s. These runs predate the shared continuation credit, early pin release and FIFO opens. Re-run the paired matrix for the final #423 candidate. The #140 box remains open for shared replay across lagging slots given the nearly four-minute 100-slot catch-up.
