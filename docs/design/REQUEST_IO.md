# Request I/O

This note covers the network side of the request path for #138: how connections are polled, read, dispatched and answered, what that costs, and the order of the changes that reduce it.
The connection model itself (ownership, admission, cancellation, deadlines) is in [connections](CONNECTIONS.md); every change here keeps its rules.
The [depth-one request latency trace](REQUEST_LATENCY.md) follows point requests over loopback and documents the sampled benchmark stages.

## Sparse block batches

Rectangular reads already use GET AREA or GET BLOCKS with TO, and AGGREGATE reduces the selection on the server.
GET BLOCKS with a point list reads arbitrary points using one table lease and resolves the projection once.
It decodes one point at a time with the existing point-read paths and reserves more output credit as the measured reply grows.
The store still takes its ordinary read lock for each point. A shared snapshot requires a transaction.

Outside a transaction, SET CHUNK BLOCKS edits a private copy under the chunk's exclusive lock.
An unconditional batch uses the ordinary single-frame write path. A conditional batch also establishes a rollback boundary and logs the full fixed payload and presence spans.
The edit list avoids a chunk-form round trip while retaining the cost of copying the chunk's state.
Inside a transaction, the fixed-state size is checked before loading the chunk and the resulting staged state is checked before publication.
Point-list read-set additions, staged edits, and a staged message become visible to the transaction at the statement decision.
The plain point paths gain no storage locks, allocations, system calls or clock reads.

The server integration test counts four sequential point statements and their actual RESP3 reply bytes against each batch form.
For four u8 rows with WITH SCHEMA, the test expects four statements and 64 reply bytes to become one statement and 44 reply bytes.
For four individual writes with one-digit version replies, it expects four statements and 16 reply bytes to become one statement and 4 reply bytes.
The counts exclude setup and transport overhead. A pipeline can already remove the sequential client waits while still sending the separate statements and replies.

## Current path

The listener thread waits on the listening socket with `poll` or `WSAPoll`, calls `accept` on a blocking listener, configures each accepted socket and publishes it to `IdleIo`. The listener can also wait on a stop-aware backoff after accept errors. No statement worker serves accept or greeting ([listener](../../src/server.cpp#L301), [socket setup](../../src/server_socket.cpp#L437), [handoff](../../src/server_idle.cpp#L95)).

`IdleIo` owns idle connections, partial requests, PROXY headers, TLS handshakes, HELLO and authentication, and unfinished ordinary replies. It waits using epoll on Linux, kqueue on macOS and FreeBSD, or a reused `WSAPoll` or `poll` array. TLS reads and handshakes track `SSL_ERROR_WANT_READ` or `SSL_ERROR_WANT_WRITE` on the nonblocking socket. A queued complete statement, a line credit refusal, and the FIFO for payload credit park with the I/O owner. The ordinary workers' pending queue condition variable is shared across connections ([initialization](../../src/server_idle.cpp#L209), [TLS handshake](../../src/server_idle.cpp#L1088), [framing](../../src/server_idle.cpp#L393), [worker queue](../../src/server.cpp#L661)).

`IdleIo` routes `CREATE INDEX` to a dedicated worker with one pending slot. The worker hands the result back to `IdleIo` for writing and subsequent requests on that connection ([dispatch](../../src/server_idle.cpp#L1215), [index worker](../../src/server.cpp#L631), [reply handoff](../../src/server_connection.cpp#L250)).

### Worker socket waits

| Phase | At `0036448d` | Current path |
| --- | --- | --- |
| Follow-on request | One plain POSIX `recv` with a 2 ms socket timeout, then a per-worker `poll` or `WSAPoll` on the one client and a wake descriptor. TLS and Windows went straight to that readiness wait. The worker could be held to the idle deadline and yield on queued work, KILL or shutdown. See `src/server_connection.cpp:250,310,357,409` and `src/server_idle.cpp:347,368` at that revision. | After the one eligible plain POSIX receive, an empty result hands the connection to `IdleIo`. A TLS or Windows worker with no buffered input hands off immediately. Buffered requests or one read of already-buffered TLS data can stay on the worker. All general readiness waits go to `IdleIo` ([worker path](../../src/server_connection.cpp#L250), [receive bound](../../src/server_connection.cpp#L305)). |
| Ordinary and large replies | The worker encoded up to 65536 bytes of a continuation and tried one bounded-buffer write. A kept plain POSIX socket used `SO_SNDTIMEO=2 ms`. TLS and Windows writes already used nonblocking sockets. The I/O owner handled the rest. See `src/server_connection.cpp:247,332` and `src/server_idle.cpp:745,763,927` at that revision. | The worker still makes its first bounded write attempt. Plain POSIX sends use `MSG_DONTWAIT`, while TLS keeps its offset and requested write length on `WANT_READ` or `WANT_WRITE`. A short write or any remaining continuation hands off to `IdleIo`, which owns subsequent writes ([writer](../../src/server_idle.cpp#L726), [continuations](../../src/server_idle.cpp#L930)). |
| Deferred gathered replies | The shared I/O owner could drain the prefix while its worker ran the successor. The worker could wait for removal of that prefix's poller registration. | The registration acknowledgement still uses a per-prefix condition wait, including for TLS. The I/O owner processes the release request even if the socket remains blocked ([reclamation](../../src/server_idle.cpp#L700)). |
| Backup streams | The statement worker waited for unfinished write producers at the consistency cut before output. It then produced and wrote each file fragment, waited on its own poller under backpressure, and could wait for `IdleIo` to unregister the peer-input guard before the terminal frame or teardown. | These waits remain. The cut wait observes cancellation, and output progress renews the write deadline while the worker stays assigned to the backup ([cut](../../src/backup_create.cpp#L238), [stream](../../src/server_idle.cpp#L792), [catalog producer](../../src/backup_create.cpp#L508)). |

Each ordinary request read still takes at most 4096 bytes. Line credit covers the negotiated line bound plus one read. A read can buffer several requests, which are framed and executed in connection order.

`FeedIo` owns WATCH sockets, including replication pushes, after the WATCH reply. It uses its shared readiness poller for control reads, TLS writes and plain `writev` or `WSASend` writes. A blocked watch keeps its output and waits for readiness or a deadline on that owner. Slot catch-up has a shared scheduler wait and still sweeps every 100 ms for deferred ACK persistence and terminal state. Slot takeover admission can keep a statement worker waiting on the old watch's teardown condition. A joining partitioned-slot `MEMBER` waits on a statement worker until older ready generations release overlapping partitions. On the receiving side, `APPLY` goes through ordinary request framing and executes storage work on a statement worker ([feed transport](../../src/server_feed.cpp#L686), [feed loop](../../src/server_feed.cpp#L1108), [takeover](../../src/slot_watch.cpp#L430), [member admission](../../src/table_catalog.cpp#L954), [member wait](../../src/slot_watch.cpp#L113), [APPLY](../../src/engine_cql.cpp#L3882)).

## Reply gathering

The first gathering change (`9e841de7`) let a worker stage a small reply when it had a bare PING buffered. The worker can now look ahead to a complete, frame-free GET BLOCK, SET BLOCK or DELETE BLOCK line as well. The normal parser and execution path still process each request in order. Gathering requires `--auth none`, slow-statement logging and the connection's statement timeout disabled, and no open transaction. It uses the existing data line credit and tries the connection record mutex without waiting before staging output. Before parsing and publishing a point statement, the worker releases that mutex for session controls and schedules the prefix flush.

- A group holds at most 16 replies and 4096 encoded bytes. Its buffer takes a 4096-byte reservation from a separate 16 MiB pool, including while a deferred timer retains it or after a short write. A full pool leads to an ordinary write. The ordinary 64 KiB reservation and larger-reply admission still cover each reply being built. If the next reply exceeds the group's remaining bytes, the worker sends the prefix and then that reply separately. No extra input is read to fill a group.
- An ordinary error can occupy any position in a group. A connection-closing reply follows earlier replies and no statement behind it starts. The worker drains a prefix before the parser rejects an overlong line or starts work that needs frames, an I/O control handoff, or a watch or stream. A transaction's BEGIN, COMMIT and ROLLBACK keep their own replies. Replies within a transaction are written separately.
- A decision-entered reply can end a group. The worker sends that result before starting subsequent work. Consecutive changing SET BLOCK requests therefore each send their own result. A short write keeps the decision status and sends the remaining bytes through the I/O owner.
- The first ready reply starts the output deadline. When a buffered point request follows a prefix, the worker schedules its flush on `IdleIo` for 2 ms after the first reply became ready, capped at half the configured output interval. The worker can reclaim and send the group first. If the I/O owner gets there first, it can send the prefix during admission or execution of the point request and wait on socket readiness after a short write. The worker reclaims the exact buffer and cursor after any readiness registration is removed. TLS retries keep the same bytes and requested length. Progress renews the deadline, and every attempt to write a gathered buffer checks it. A stalled output closes the transport, and already-running work can still finish. If the worker hands back a user admission refusal, `IdleIo` checks that reply's own deadline before writing it.
- Starting the successor uses the same prefix lock as publishing transport failure. If the prefix has failed or its unsent bytes have expired, the worker closes the connection before invoking the successor. Timer allocation failure closes the affected transport, and logging follows failure publication and any registration removal. Reclamation queues the specific armed prefix for removal without visiting other pipelines.

## Costs

1. Both pollers still scan the registered descriptor array on Windows and other platforms using `poll`. A publication wake can still revisit all feed subscriptions on any platform.
2. A depth-one plain POSIX request that arrives complete during the bounded receive retains the existing send and receive calls, reply reservation and two transport clock readings. No per-request lock, allocation, syscall or clock read is added on that path. Its first kept receive needs one fewer `setsockopt`, and later writes use a flag on the same `send` call. A fully buffered pipeline stays with the worker as before. Gathering has a record try-lock, its reserved batch allocation and copy, and for point successors the existing deferred flush and prefix lock.
3. After an empty POSIX receive, handoff restores nonblocking mode. `ParkClient` takes the lifecycle mutex to obtain `IdleIo`, then publishes the connection under the I/O owner's mutex. TLS and Windows with no buffered bytes use the same handoff without the socket mode change. The next ordinary point request makes three credit acquisitions. The I/O owner takes unclassified line credit, replaces it with data-line credit after classification, and the worker acquires the 65536-byte reply reservation. Each acquisition allocates a credit object and a shared-pointer control block and takes the pool mutex. Compared to retaining a worker in its private poll, this path also adds wake and readiness registration work, shared queue locks and a worker wake, and clock samples. Queue and buffer growth can add allocations. Dispatch and KILL no longer scan waiting workers. Only the first service of an already-due quiet handoff can probe for input before closure. These costs require separate depth-one measurements on the affected paths.
4. A large frame or long pipeline still takes one system call per 4096 bytes. Increasing the read size requires charging the new read size in the line budget.

## What remains

- The brief plain POSIX receive is still a socket wait on the statement worker. Removing it requires a replacement that meets the depth-one throughput and latency budgets.
- `BACKUP STREAM` needs a resumable producer and output handoff that keep disk work off the shared socket owner, preserve the output credit and keep the consistency cut, final-frame decision and cleanup intact. The cut wait, deferred prefix reclamation, slot takeover and partitioned-slot member admission can still hold workers.
- The listener can still block in `accept` after stale readiness and waits on its own backoff. Portable poll backends still scan their arrays, and publication wakes and slot sweeps still visit subscriptions.
- Broader gathering would need to handle authenticated admission, configured statement deadlines and requests with parameter frames. Decision-entered, streaming and transaction boundaries still constrain those extensions.
- Paired runs are still needed for registered readiness, gathering and the new handoff. Record absolute blocks/s and p50/p99 for world, canvas and simulation, plus the method and machine, before merging the handoff change or closing the box.

### Feed delivery costs

Previously, each feed pass made one `poll` or `WSAPoll` call, rebuilt the descriptor lists in reused vectors, and rebuilt the table-count map with a node allocation per distinct table and bucket allocation as it grew. Eligible silent sockets normally each took a `recv` or `SSL_read` probe ending in would-block. Slot catch-up allocated a snapshot of its slot list on each nonempty pass.

Now, each feed pass still makes one wait call. On epoll and kqueue a socket-only wake returns ready sockets, and a timer-only wake visits the due watches. The table-count map persists, and the work vectors and heaps reuse their capacity. Publication wakes still check watches for output, while input runs on readiness or a buffered continuation. A blocked socket waits for write readiness, with a best-effort write for terminal controls or when its write deadline expires.

Interest changes cost one `epoll_ctl` on Linux or up to two `kevent` changes for read and write filters. An unchanged interest requires no registration call. The portable poll backend updates its array in memory and can allocate an index node when a parked socket resumes. Ownership and registration records allocate when watches join, and the work vectors and heaps allocate when their capacity grows.

Publication still uses the existing coalesced wake send and drain. A push adds no unconditional socket syscall or scheduler allocation. Existing frame allocation, TLS writes, and plain scatter writes remain in the delivery path. A timed slot takes its existing receipt mutex once more per worker pass to schedule the next ACK deadline. Taking queued slot output signals its worker once per batch. A successful write signals after recording completed receipts, and released credit can also serve blocked slots on the same table. These signals use the worker's existing mutex to mark pending work. The I/O and catch-up owners scan notification flags on targeted wakes and run delivery only for the selected watches. Ordinary requests add no locks, allocations, socket calls, or clock reads.

## Method

`chunkdb_server_bench` measures requests/s, blocks/s and p50/p99 per scenario. `--idle-connections N` adds N silent connections after login. `--pipeline-burst` encodes up to `--pipeline` complete requests in one send buffer and drains its replies before building the next batch. A batch takes at most 4096 bytes, with larger requests sent alone. The report counts submitted batches in `request_bursts`. TCP can still divide a batch across server reads.

Build both Release benchmarks with the same benchmark driver changes for paired spawn runs, keeping main's server path for the baseline. Run the following on both builds with the same machine, compiler, durability mode, seed and run count.

```
chunkdb_server_bench --server-mode spawn --port 0 --tests ping,set,get,world,canvas,simulation --clients 50 --server-workers 50 --requests 200000 --pipeline 1 --output json
chunkdb_server_bench --server-mode spawn --port 0 --tests ping,set,get,world,canvas,simulation --clients 50 --server-workers 50 --requests 200000 --pipeline 16 --pipeline-burst --output json
chunkdb_server_bench --server-mode spawn --port 0 --tests ping,set,get,world,canvas,simulation --clients 50 --server-workers 50 --requests 200000 --pipeline 16 --idle-connections 5000 --output json
```

The third run needs a descriptor limit above 10100 for the bench process (`ulimit -n`), since it holds both ends of every connection.
Depth 1 is the sequential regression control. Compare depth 16 `ping` and `get` across revisions for gathering. Record absolute requests/s, blocks/s and p50/p99, including the `world`, `canvas` and `simulation` rows. The idle-connection run measures readiness costs and the `set` and `world` rows can also measure larger reads.

For the handoff comparison, use `0036448d` as the baseline and the candidate server revision as the second build. Add a depth-one plain TCP run with a fixed 10 ms gap after each complete reply to exercise quiet handoffs. Also pair depth-one TLS runs with the same certificate, TLS version, client driver, and operation sequence on both servers. The checked-in benchmark uses plain TCP and its idle-connection option leaves those clients silent, so run the paced and TLS cases with a driver that can send the same workload with those settings. Report throughput over wall time and per-request latency from send to complete reply, excluding the deliberate gap from the latency sample. Confirm the handoffs in a separate socket trace so tracing stays out of the timed runs.

Confirm gathering separately from the timing runs. For example, on Linux run:

```sh
strace -f -yy -e trace=sendto,sendmsg,write,writev -o ping.writes \
  chunkdb_server_bench --server-mode spawn --port 0 --tests ping --clients 1 --server-workers 1 \
  --requests 16000 --pipeline 16 --pipeline-burst --output json
```

Use the reported listener port to identify writes on the server end of the application socket. Count successful reply writes and divide by completed requests. A write containing several consecutive `+PONG` replies confirms gathering. Repeat with `--tests get` and count complete RESP values in each write. Exclude setup traffic, HELLO, wake sockets and client sends. Keep the raw trace apart from the timing results.

For feed readiness, pair a no-watch run with otherwise identical runs using `--watch default:64 --watch-mode progress` and `--watch default:64 --watch-mode ordinary`. Use `--watch-delivery measure --report-cpu` on the watched runs and `--report-cpu` on the control. Record request throughput and latency, process and reader CPU, delivered pushes, resyncs and catch-up time on both revisions. Repeat with `--watch default:64:slots` for durable delivery.

For idle-slot scheduling, measure an additional interval with 64 slot watches and no writes. Stagger subscriptions across one progress interval so separate deadlines can wake the worker. Record the interval, progress frames received, and CPU and context switches for the server and the catch-up thread on both revisions.

## Measurements

Each run is recorded here with its numbers, machine, build and run count before the change it measures merges.
Paired results for registered readiness polling on `IdleIo` and `FeedIo` are pending.
Paired depth-one and burst results for PING and point reply gathering are pending before merge, including blocks/s and p50/p99 for world, canvas and simulation.
Paired quiet-handoff and depth-one TLS results for the handoff change are pending before merge.
