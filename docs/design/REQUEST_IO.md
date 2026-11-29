# Request I/O

This note covers the network side of the request path for #138: how connections are polled, read, dispatched and answered, what that costs, and the order of the changes that reduce it.
The connection model itself (ownership, admission, cancellation, deadlines) is in [connections](CONNECTIONS.md); every change here keeps its rules.

## Current path

One I/O thread (`IdleIo`) owns connections that are between statements, logging in, or writing a control reply.
It keeps socket interest registered with epoll on Linux and kqueue on macOS and FreeBSD, and reuses a `WSAPoll` array on Windows or a `poll` array on other platforms.
It serves connections with readiness events, due deadlines, buffered input or a state change, and retries connections waiting for queue space or line credit when it wakes.
One feed thread (`FeedIo`) owns watching connections and uses the same registered poller. Socket readiness, a due deadline, buffered work, or slot output can serve a single watch. Shared source publication and rights notifications still visit all watches, and membership changes refresh their per-table shares. A registration failure closes the affected watch after any slot claim is released. A clean socket read EOF is handled by the reader after any queued controls.
The feed I/O heap schedules ordinary progress pushes and stalled excess-output deadlines. The slot catch-up worker has its own heap for durable progress and the oldest sent, unacknowledged mutation. The worker still sweeps every 100 ms when idle for deferred ACK persistence and terminal slot state.
A complete statement goes to the pending queue; a free worker takes it, runs it, writes its reply with the connection's ordinary 65536-byte reservation, and keeps the connection while its buffer holds more requests.
After a reply the worker waits once in a receive bounded by `kWorkerReceiveWaitMs` for the next request of a plain POSIX connection, then on a poller of its own until another request needs a worker.
Every read, on the I/O thread or a worker, takes at most 4096 bytes; line credit is charged as the line bound plus that one read.
Every reply is sent before the next buffered request is parsed, so a pipeline of N requests costs N sends.

## Costs

1. Both pollers still scan the registered descriptor array on Windows and other platforms using `poll`. A publication wake can still revisit all feed subscriptions on any platform.
2. One send per reply: pipelined small requests pay one system call each for their replies.
3. 4096-byte reads: a large frame or a long pipeline pays one system call per 4096 bytes.

## Changes, in order

1. Readiness polling with registered interest is implemented for both I/O owners. Each feed heap keeps at most one entry per watch and moves that entry as the earliest deadline changes.
2. Gathered replies: while a worker's connection has another complete request buffered and its reply credit allows, the next reply is appended to the unsent one and both go in one send; a reply after an irreversible decision is never held behind a request that could fail, and the output deadline still counts from the first unsent byte.
3. Larger reads: reads take up to the free room of the connection's line credit, and line credit is charged as the line bound plus that read size, so the aggregate line bound still holds.

Each change is its own PR on the request path, measured with the commands below before and after, with absolute numbers, the machine and the run count.

### Feed delivery costs

Previously, each feed pass made one `poll` or `WSAPoll` call, rebuilt the descriptor lists in reused vectors, and rebuilt the table-count map with a node allocation per distinct table and bucket allocation as it grew. Eligible silent sockets normally each took a `recv` or `SSL_read` probe ending in would-block. Slot catch-up allocated a snapshot of its slot list on each nonempty pass.

Now, each feed pass still makes one wait call. On epoll and kqueue a socket-only wake returns ready sockets, and a timer-only wake visits the due watches. The table-count map persists, and the work vectors and heaps reuse their capacity. Publication wakes still check watches for output, while input runs on readiness or a buffered continuation. A blocked socket waits for write readiness, with a best-effort write for terminal controls or when its excess-output deadline expires.

Interest changes cost one `epoll_ctl` on Linux or up to two `kevent` changes for read and write filters. An unchanged interest requires no registration call. The portable poll backend updates its array in memory and can allocate an index node when a parked socket resumes. Ownership and registration records allocate when watches join, and the work vectors and heaps allocate when their capacity grows.

Publication still uses the existing coalesced wake send and drain. A push adds no unconditional socket syscall or scheduler allocation. Existing frame allocation, TLS writes, and plain scatter writes remain in the delivery path. A timed slot takes its existing receipt mutex once more per worker pass to schedule the next ACK deadline. Taking queued slot output signals its worker once per batch. A successful write signals after recording completed receipts, and released credit can also serve blocked slots on the same table. These signals use the worker's existing mutex to mark pending work. The I/O and catch-up owners scan notification flags on targeted wakes and run delivery only for the selected watches. Ordinary requests add no locks, allocations, socket calls, or clock reads.

## Method

`chunkdb_server_bench` measures requests/s, blocks/s and p50/p99 per scenario; `--idle-connections N` adds N connections that log in before each scenario and stay silent until it ends.
Spawn mode, from a Release build:

```
chunkdb_server_bench --server-mode spawn --port 0 --tests ping,set,get,world,canvas,simulation --clients 50 --server-workers 50 --requests 200000 --pipeline 1 --output json
chunkdb_server_bench --server-mode spawn --port 0 --tests ping,set,get,world,canvas,simulation --clients 50 --server-workers 50 --requests 200000 --pipeline 16 --output json
chunkdb_server_bench --server-mode spawn --port 0 --tests ping,set,get,world,canvas,simulation --clients 50 --server-workers 50 --requests 200000 --pipeline 16 --idle-connections 5000 --output json
```

The third run needs a descriptor limit above 10100 for the bench process (`ulimit -n`), since it holds both ends of every connection.
Change 1 is judged by the third run against the second, change 2 by the second against the first, and change 3 by the `set` and `world` rows.

For feed readiness, pair a no-watch run with otherwise identical runs using `--watch default:64 --watch-mode progress` and `--watch default:64 --watch-mode ordinary`. Use `--watch-delivery measure --report-cpu` on the watched runs and `--report-cpu` on the control. Record request throughput and latency, process and reader CPU, delivered pushes, resyncs and catch-up time on both revisions. Repeat with `--watch default:64:slots` for durable delivery.

For idle-slot scheduling, measure an additional interval with 64 slot watches and no writes. Stagger subscriptions across one progress interval so separate deadlines can wake the worker. Record the interval, progress frames received, and CPU and context switches for the server and the catch-up thread on both revisions.

## Measurements

Each run is recorded here with its numbers, machine, build and run count before the change it measures merges.
Paired results for registered readiness polling on `IdleIo` and `FeedIo` are pending.
