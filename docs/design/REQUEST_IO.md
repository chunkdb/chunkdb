# Request I/O

This note covers the network side of the request path for #138: how connections are polled, read, dispatched and answered, what that costs, and the order of the changes that reduce it.
The connection model itself (ownership, admission, cancellation, deadlines) is in [connections](CONNECTIONS.md); every change here keeps its rules.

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

The listener thread polls the listening socket, accepts and configures each socket, then publishes the new connection to `IdleIo` ([listener](../../src/server.cpp#L301), [handoff](../../src/server_idle.cpp#L87)).
One I/O thread (`IdleIo`) owns connections that are between statements, logging in, or writing a control reply or the rest of a statement reply.
It keeps socket interest registered with epoll on Linux and kqueue on macOS and FreeBSD, and reuses a `WSAPoll` array on Windows or a `poll` array on other platforms.
It serves connections with readiness events, due deadlines, buffered input or a state change, and retries connections waiting for queue space or line credit when it wakes. Parameter bodies can also wait in a FIFO for payload credit ([framing and admission](../../src/server_idle.cpp#L363), [event loop](../../src/server_idle.cpp#L1115)).
A complete data statement goes to the pending queue under the queue mutex. A worker wakes on the queue condition variable, takes the statement, executes it and starts its reply with the ordinary 65536-byte reservation. It retains the connection for complete buffered requests. Storage work can wait on table or chunk admission and on durability I/O ([worker queue](../../src/server.cpp#L603), [worker transport](../../src/server_connection.cpp#L25)).
After a reply the worker can wait once in a receive bounded by `kWorkerReceiveWaitMs` (2 ms) on plain POSIX, then on its own poller until the connection is readable or the worker must yield. TLS and Windows skip the bounded receive. Workers and the listener use `WSAPoll` on Windows and `poll` on POSIX. Windows uses readiness polling across these paths.
Every read, on the I/O thread or a worker, takes at most 4096 bytes. Line credit is charged as the line bound plus that one read. A read can buffer several requests, which are framed and executed one at a time in connection order.
One feed thread (`FeedIo`) takes exclusive ownership after the WATCH reply. It reads watch controls, orders them with pushes and writes both from one queue. Its plain sockets already use `writev` or `WSASend` for adjacent output frames. TLS writes one frame or part of one at a time. It keeps socket interest registered using the same poller as `IdleIo`. After UNWATCH drains, the connection returns to `IdleIo` ([feed I/O](../../src/server_feed.cpp#L814), [readiness loop](../../src/server_feed.cpp#L942)).
Socket readiness, a due deadline, buffered work, or slot output can serve a single watch. Shared source publication and rights notifications still visit all watches, and membership changes refresh their per-table shares. A registration failure closes the affected watch after any slot claim is released. The reader handles a clean read EOF after queued controls.
The feed I/O heap schedules ordinary progress pushes and stalled writes for slot members and excess output. The slot catch-up worker has its own heap for durable progress and the oldest sent, unacknowledged mutation. The worker still sweeps every 100 ms for deferred ACK persistence and terminal slot state.

## Reply gathering

The first gathering change (`9e841de7`) let a worker stage a small reply when it had a bare PING buffered. The worker can now look ahead to a complete, frame-free GET BLOCK, SET BLOCK or DELETE BLOCK line as well. The normal parser and execution path still process each request in order. Gathering requires `--auth none`, slow-statement logging and the connection's statement timeout disabled, and no open transaction. It uses the existing data line credit and tries the connection record mutex without waiting before staging output. Before parsing and publishing a point statement, the worker releases that mutex for session controls and schedules the prefix flush.

- A group holds at most 16 replies and 4096 encoded bytes. Its buffer takes a 4096-byte reservation from a separate 16 MiB pool, including while a deferred timer retains it or after a short write. A full pool leads to an ordinary write. The ordinary 64 KiB reservation and larger-reply admission still cover each reply being built. If the next reply exceeds the group's remaining bytes, the worker sends the prefix and then that reply separately. No extra input is read to fill a group.
- An ordinary error can occupy any position in a group. A connection-closing reply follows earlier replies and no statement behind it starts. The worker drains a prefix before the parser rejects an overlong line or starts work that needs frames, an I/O control handoff, or a watch or stream. A transaction's BEGIN, COMMIT and ROLLBACK keep their own replies. Replies within a transaction are written separately.
- A decision-entered reply can end a group. The worker sends that result before starting subsequent work. Consecutive changing SET BLOCK requests therefore each send their own result. A short write keeps the decision status and sends the remaining bytes through the I/O owner.
- The first ready reply starts the output deadline. When a buffered point request follows a prefix, the worker schedules its flush on `IdleIo` for 2 ms after the first reply became ready, capped at half the configured output interval. The worker can reclaim and send the group first. If the I/O owner gets there first, it can send the prefix during admission or execution of the point request and wait on socket readiness after a short write. The worker reclaims the exact buffer and cursor after any readiness registration is removed. TLS retries keep the same bytes and requested length. Progress renews the deadline, and every attempt to write a gathered buffer checks it. A stalled output closes the transport, and already-running work can still finish. If the worker hands back a user admission refusal, `IdleIo` checks that reply's own deadline before writing it.
- Starting the successor uses the same prefix lock as publishing transport failure. If the prefix has failed or its unsent bytes have expired, the worker closes the connection before invoking the successor. Timer allocation failure closes the affected transport, and logging follows failure publication and any registration removal. Reclamation queues the specific armed prefix for removal without visiting other pipelines.

## Costs

1. Both pollers still scan the registered descriptor array on Windows and other platforms using `poll`. A publication wake can still revisit all feed subscriptions on any platform.
2. With depth one, `pending.empty()` bypasses lookahead and batch admission. The worker calls the same ordinary writer with its existing post-execution clock reading, reply reservation, and receive path. There are no new per-request locks, heap allocations, syscalls or clock reads. Batches take a record try-lock, reserve and allocate their buffer, and copy staged bytes once. A point successor also pays one timer publication per batch. Successors with an armed prefix take its mutex and check the clock if it still has unsent bytes. The deferred I/O path takes a nonblocking send and registers interest if more bytes remain.
3. 4096-byte reads: a large frame or a long pipeline pays one system call per 4096 bytes.

## Changes, in order

1. Readiness polling with registered interest is implemented for both I/O owners. Each feed heap keeps at most one entry per watch and moves that entry as the earliest deadline changes.
2. The bounded point pipeline gathers replies and lets the transport owner flush them during a slow point statement. Broader gathering would need to handle authenticated admission, configured statement deadlines, and requests with parameter frames. Decision-entered, streaming and transaction boundaries still constrain those extensions.
3. Larger reads can take up to the free room of the connection's line credit. Charge the line bound plus the new read size to preserve the aggregate line bound.

Each change is its own PR on the request path, measured with the commands below before and after, with absolute numbers, the machine and the run count.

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
