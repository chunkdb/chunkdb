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

The listener thread waits on the nonblocking listening socket and a shutdown wake channel with `poll` or `WSAPoll`. If readiness goes stale, `accept` returns would-block and the listener waits again. Accept resource errors such as descriptor exhaustion suppress listener interest for 250 ms. A poll resource failure uses the same interval on a stop-aware condition because the poll of the wake channel itself may fail. A broken listener or wake channel ends the run. Stop wakes these waits as soon as it publishes the stop state, before collecting statements for cancellation. The listener thread closes its own socket after removing its publication, then joins the connection owners. It configures each accepted socket before publishing it to `IdleIo` ([listener](../../src/server.cpp), [accept backoff](../../src/server_socket.cpp#L395), [handoff](../../src/server_idle.cpp#L122)).

`IdleIo` owns idle connections, partial requests, PROXY headers, TLS handshakes, HELLO and authentication, and unfinished ordinary replies. It waits using epoll on Linux, kqueue on macOS and FreeBSD, or a reused `WSAPoll` or `poll` array. TLS reads and handshakes track `SSL_ERROR_WANT_READ` or `SSL_ERROR_WANT_WRITE` on the nonblocking socket. A complete statement refused by the worker queue, a line credit refusal, and the FIFO for payload credit park with the I/O owner.

After unregistering a ready plain socket, `IdleIo` can assign the framed statement directly to the most recently parked worker. The worker waits on a private condition variable without holding a connection. Dispatch reserves that worker and publishes the assignment under the pending mutex, then wakes it after unlocking. A worker parks only with an empty FIFO. When all workers are assigned or busy, requests enter the existing bounded FIFO and are popped in order. The I/O owner retains a refused request until queue space returns. Assigned and queued statements use the same `StatementControl::Start` arbitration with cancellation and timeout. TLS uses the shared queue and its existing worker wake policy. [Dispatch](../../src/server_connection.cpp), [worker loop](../../src/server.cpp)

`IdleIo` routes `CREATE INDEX` to a dedicated worker with one pending slot. The worker hands the result back to `IdleIo` for writing and subsequent requests on that connection ([dispatch](../../src/server_idle.cpp#L1267), [index worker](../../src/server.cpp#L666), [reply handoff](../../src/server_connection.cpp#L263)).

### Worker socket waits

| Phase | At `0036448d` | Current path |
| --- | --- | --- |
| Follow-on request | One plain POSIX `recv` with a 2 ms socket timeout, then a per-worker `poll` or `WSAPoll` on the one client and a wake descriptor. TLS and Windows went straight to that readiness wait. The worker could be held to the idle deadline and yield on queued work, KILL or shutdown. See `src/server_connection.cpp:250,310,357,409` and `src/server_idle.cpp:347,368` at that revision. | The default on eligible plaintext POSIX connections is one receive with a 2 ms socket timeout. The opt-in spin can detect a ready follow-on request before that receive and use a nonblocking read. With no buffered input, an eligible TLS worker waits once with a 2 ms `poll` or `WSAPoll` timeout, then uses nonblocking `SSL_read` on readiness. An empty receive or a wait without readiness hands the connection to `IdleIo`. Plain Windows connections hand off when they run out of buffered input. All general readiness waits go to `IdleIo`. [Worker path](../../src/server_connection.cpp#L285) |
| Ordinary and large replies | The worker encoded up to 65536 bytes of a continuation and tried one bounded-buffer write. A kept plain POSIX socket used `SO_SNDTIMEO=2 ms`. TLS and Windows writes already used nonblocking sockets. The I/O owner handled the rest. See `src/server_connection.cpp:247,332` and `src/server_idle.cpp:745,763,927` at that revision. | The worker still makes its first bounded write attempt. Plain POSIX sends use `MSG_DONTWAIT`, while TLS keeps its offset and requested write length on `WANT_READ` or `WANT_WRITE`. A short write or any remaining continuation hands off to `IdleIo`, which owns subsequent writes ([writer](../../src/server_idle.cpp#L773), [continuations](../../src/server_idle.cpp#L964)). |
| Deferred gathered replies | The shared I/O owner could drain the prefix while its worker ran the successor. The worker could wait for removal of that prefix's poller registration. | The registration acknowledgement still uses a per-prefix condition wait, including for TLS. The I/O owner processes the release request even if the socket remains blocked ([reclamation](../../src/server_idle.cpp#L745)). |
| Backup streams | The statement worker waited for unfinished write producers at the consistency cut, then produced and wrote file fragments. It waited on a private poller for the socket and on `IdleIo` to unregister the peer-input guard before the terminal frame. | The worker prepares the cut and validated private copy, then releases its worker slot. A separate producer reads one fragment per job and `IdleIo` writes it with the shared poller. The input registration follows the handoff into `IdleIo`, which admits the terminal frame before its first write. |

Each ordinary request read still takes at most 4096 bytes. Line credit covers the negotiated line bound plus one read. A read can buffer several requests, which are framed and executed in connection order.

| Phase | Readiness and bounds |
| --- | --- |
| TLS handshake and writes | `IdleIo` checks the handshake deadline before each `SSL_accept` attempt, including when the last record is readable. An ordinary TLS reply attempts at most one 16 KiB record per write attempt. A retry keeps the exact buffer, offset and offered length. Remaining output stays reserved until completion or close, and a successful write renews the progress deadline for remaining bytes. [Handshake and writer](../../src/server_idle.cpp) |
| Requests larger than a receive buffer | The parameter decoder retains its cursor across reads while `IdleIo` owns the socket. After a worker consumes a buffered or briefly received fragment, it parks the incomplete request. The checked request reservation covers the whole retained payload. Each frame header and body has its own absolute interval after login. A wait for payload credit has a separate bounded interval in the FIFO. [Worker handoff](../../src/server_connection.cpp#L314), [framing and credit](../../src/server_idle.cpp#L426) |
| Replication pushes | `FeedIo` owns `WATCH REPLICATION` after the WATCH reply and writes pushes on its shared poller using the ordinary feed's TLS or scatter-write path. When an ordinary watch exceeds its output share, the feed discards unsent pushes and queues `resync`, preserving a partial or pinned frame. Slot watches track write progress for excess frames or member output, with separate configured ACK deadlines where applicable. `APPLY` receives a complete frame through ordinary request admission, then runs storage work on a worker. [Feed transport](../../src/server_feed.cpp), [APPLY](../../src/engine_cql.cpp#L3993) |
| Connection admission | The listener waits only for readiness, the 250 ms resource backoff or shutdown. `IdleIo` acquires the source handshake ticket and serves the greeting within its transport intervals. Complete ordinary statements that cannot enter the bounded worker queue stay on `IdleIo`; HELLO and session controls use reserved admission. [Listener](../../src/server.cpp), [handshake and statement dispatch](../../src/server_idle.cpp) |

### Waits required by ownership and publication

- A reclaimed deferred reply can still wait for `IdleIo` to acknowledge removal of its exact registration. The worker must have that acknowledgement before it can use or close the socket. The release wakes `IdleIo`, which drains the release queue before servicing sockets, and poller teardown also acknowledges it. Removal depends on the I/O owner running, with no independent wall-clock timeout or need for the peer to read. [Reclamation and I/O loop](../../src/server_idle.cpp)
- Slot takeover and partitioned-slot member admission still wait for the previous generation to finish. Both publish their reservation at the statement decision and release table admission before waiting. Takeover needs accepted ACKs persisted and the old socket closed. A member must wait for overlapping owners to relinquish their assignment. A pending WATCH reply on `IdleIo` retains its ordinary output progress deadline. The feed owners wake on the fences and a stalled rebalance control gets one final nonblocking attempt before the feed closes. Completion depends on feed cleanup and storage progress, without a fixed wall-clock limit after the decision. Slot catch-up itself has a shared scheduler wait with a 100 ms sweep for deferred ACK persistence and terminal state. [Takeover and member admission](../../src/table_catalog.cpp#L951), [claim waits](../../src/slot_watch.cpp#L113), [feed teardown](../../src/server_feed.cpp#L847)
- Authentication tickets and enabled statement rate limits take the user incarnation's mutex to serialize counters and verifier changes. Admission checks the limit once while holding it and returns the corresponding refusal if full. Rate-window maintenance visits at most 65536 entries. Neither operation waits for a client to release capacity. [User admission](../../src/user_admission.cpp#L161)
- The plain POSIX worker's bounded receive uses a 2 ms socket timeout, subject to kernel timer rounding. It is allowed only with idle-deadline margin and no published worker shortage. It keeps the sequential round trip on the same worker if input arrives within that receive. `--worker-recv-spin-us` defaults to zero. A qualified connection can probe before blocking, and a missed spin falls through to the bounded receive. [Retained receive](../../src/server_connection.cpp#L379), [receive spin and measurements](REQUEST_LATENCY.md#receive-spin-experiment)
- The TLS worker's readiness wait uses the same nominal bound and requires idle-deadline margin and no published worker shortage. It polls the client socket and a private wake channel. Dispatch signals one such worker for each queued request that cannot be covered by free or already-yielding workers. Shutdown wakes all waiters. Once a read needs more record bytes, TLS write readiness or input credit, `IdleIo` continues it. The worker can also read when OpenSSL reports buffered records after successful I/O. A retryable TLS read stops that continuation and registers the needed socket direction. [TLS wait](../../src/server_connection.cpp#L380), [TLS read](../../src/server_idle.cpp#L377)

## Reply gathering

The first gathering change (`9e841de7`) let a worker stage a small reply when it had a bare PING buffered. The worker can now look ahead to a complete, frame-free GET BLOCK, SET BLOCK or DELETE BLOCK line as well. The normal parser and execution path still process each request in order. Gathering requires `--auth none`, slow-statement logging and the connection's statement timeout disabled, and no open transaction. It uses the existing data line credit and tries the connection record mutex without waiting before staging output. Before parsing and publishing a point statement, the worker releases that mutex for session controls and schedules the prefix flush.

- A group holds at most 16 replies and 4096 encoded bytes. Its buffer takes a 4096-byte reservation from a separate 16 MiB pool, including while a deferred timer retains it or after a short write. A full pool leads to an ordinary write. The ordinary 64 KiB reservation and larger-reply admission still cover each reply being built. If the next reply exceeds the group's remaining bytes, the worker sends the prefix and then that reply separately. No extra input is read to fill a group.
- An ordinary error can occupy any position in a group. A connection-closing reply follows earlier replies and no statement behind it starts. The worker drains a prefix before the parser rejects an overlong line or starts work that needs frames, an I/O control handoff, or a watch or stream. A transaction's BEGIN, COMMIT and ROLLBACK keep their own replies. Replies within a transaction are written separately.
- A decision-entered reply can end a group. The worker sends that result before starting subsequent work. Consecutive changing SET BLOCK requests therefore each send their own result. A short write keeps the decision status and sends the remaining bytes through the I/O owner.
- The first ready reply starts the output deadline. When a buffered point request follows a prefix, the worker schedules its flush on `IdleIo` for 2 ms after the first reply became ready, capped at half the configured output interval. The worker can reclaim and send the group first. If the I/O owner gets there first, it can send the prefix during admission or execution of the point request and wait on socket readiness after a short write. The worker reclaims the exact buffer and cursor after any readiness registration is removed. TLS retries keep the same bytes and requested length. Progress renews the deadline, and every attempt to write a gathered buffer checks it. A stalled output closes the transport, and already-running work can still finish. If the worker hands back a user admission refusal, `IdleIo` checks that reply's own deadline before writing it.
- Starting the successor uses the same prefix lock as publishing transport failure. If the prefix has failed or its unsent bytes have expired, the worker closes the connection before invoking the successor. Timer allocation failure closes the affected transport, and logging follows failure publication and any registration removal. Reclamation queues the specific armed prefix for removal without visiting other pipelines.

## Costs

1. Both pollers still scan the registered descriptor array on Windows and other platforms using `poll`. A publication wake can still revisit all feed subscriptions on any platform.
2. With receive spinning and timing disabled, a depth-one plain POSIX request that arrives complete during the bounded receive retains the existing send and receive calls, reply reservation and two transport clock readings. No per-request lock, allocation, syscall or clock read is added on that path. Its first kept receive needs one fewer `setsockopt`, and later writes use a flag on the same `send` call. A fully buffered pipeline stays with the worker as before. Gathering has a record try-lock, its reserved batch allocation and copy, and for point successors the existing deferred flush and prefix lock.
3. For a TLS follow-on request with no buffered input, a worker that can wait adds one clock read, one bounded readiness syscall and two pending-queue mutex acquisitions to publish and remove the waiter. A published wake also uses the worker's wake channel. TLS listeners allocate one channel per statement worker at startup, and the worker's poll array grows on first use. When the worker receives a complete ordinary request, it retains line and reply credit and avoids registration and redispatch through `IdleIo`. OpenSSL's buffered-record checks add no socket syscalls. The worker still returns a quiet connection after the bounded wait.
4. After an empty POSIX receive, handoff restores nonblocking mode. The worker uses the `IdleIo` handle it acquired for the request and publishes the connection under the I/O owner's mutex. Quiet TLS and plain Windows connections use the same handoff without the socket mode change. The next ordinary point request makes three credit acquisitions. The I/O owner takes unclassified line credit, replaces it with data-line credit after classification, and the worker acquires the 65536-byte reply reservation. Each acquisition allocates a credit object and a shared-pointer control block and takes the pool mutex. The readiness path still pays for poller registration and removal, framing on `IdleIo`, the pending mutex, and a worker wake. Direct assignment uses storage reserved at startup and skips FIFO traffic and pending-gauge updates. Dispatch drops the old enqueue clock read, and a worker that already returned its slot skips the second pending-mutex acquisition on exit. Only the first service of an already-due quiet handoff can probe for input before closure.
5. A large frame or long pipeline still takes one system call per 4096 bytes. Increasing the read size requires charging the new read size in the line budget.
6. Listener readiness uses one additional wake channel per server and one nonblocking mode change at startup. Shutdown signals the channel under the lifecycle mutex. Established connections bypass the listener.

## What remains

At the consistency cut a BACKUP STREAM worker can still wait for write producers with cancellation and the configured statement timeout. Preparation errors can wait for `IdleIo` to acknowledge removal of the peer-input guard before the worker can return an error or close the socket. A successful preparation transfers the active guard and the 65536-byte output reservation to `IdleIo`. The catalog's single-backup lease keeps the validated private copy until the stream finishes or aborts. Each ready buffer gets `--client-io-timeout-ms` without progress. The backup producer does staged file I/O and cleanup off the readiness loop during normal service. A fragment adds a producer queue notification and a readiness wake. Ordinary requests use their existing synchronization and clock reads. [Backup preparation and guard](../../src/backup_create.cpp), [transport and decision](../../src/server_idle.cpp)

The only post-reply socket waits on a statement worker are the bounded plain POSIX receive and bounded TLS readiness wait. The optional receive spin makes nonblocking readiness probes before the plain receive. The listener, feeds and metrics HTTP each wait on their own readiness loops. The exporter uses its own outbound socket waits and has no application connection to hand off to `IdleIo`.

Portable poll backends still scan their arrays, and publication wakes and slot sweeps still visit subscriptions. Broader gathering across authenticated admission, configured statement deadlines and parameter frames is a separate optimization. Decision-entered, streaming and transaction boundaries constrain those extensions.

The #138 closure change needs paired candidate runs for registered readiness, gathering and the quiet handoff. Record absolute blocks/s and p50/p99 for world, canvas and simulation using the method below.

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

### Depth-one handoff pairs

Run the same TLS-enabled Release `chunkdb_server_bench` against `0036448d`, `2c2fc5ee` (the parent with the TLS fix), and the candidate. Set `BENCH` to that driver, `SERVER` to the server binary for the revision under test, and `LABEL` to the revision and run number. Pair against `0036448d` for the original paced gap and against `2c2fc5ee` for this change's paced, plain and TLS deltas. Alternate revisions and use the same compiler, machine, certificate, seed, workload and run count for each pair.

Start a fresh plain server in a separate terminal for each of the plain and paced commands. Wait for the server to report that it is listening before starting the benchmark.

```sh
"$SERVER" --data-dir "$(mktemp -d)" --listen-uri chunk://127.0.0.1:4242/ \
  --auth none --workers 50 --durability relaxed --client-io-timeout-ms 5000
```

Start a fresh TLS server for the TLS command. Use the same `CERT` and `KEY` on both revisions. Set `CA` to the PEM file that verifies `CERT`. The certificate must identify `127.0.0.1` in its IP subject alternative names.

```sh
"$SERVER" --data-dir "$(mktemp -d)" --listen-uri chunks://127.0.0.1:4243/ \
  --auth none --workers 50 --durability relaxed --client-io-timeout-ms 5000 \
  --tls-min-version 1.3 --tls-cert "$CERT" --tls-key "$KEY"
```

Run the corresponding benchmark command against each fresh server. The driver creates the same table before collecting measurements.

```bash
workload=(--server-mode external --create-default --tests world,canvas,simulation
          --clients 50 --requests 200000 --pipeline 1 --keyspace 512 --seed 1337
          --io-timeout-ms 5000 --log-level error --output json)

"$BENCH" "${workload[@]}" --uri chunk://127.0.0.1:4242/ > "${LABEL}-plain.json"
"$BENCH" "${workload[@]}" --uri chunk://127.0.0.1:4242/ --request-gap-ms 10 > "${LABEL}-paced.json"
"$BENCH" "${workload[@]}" --uri chunks://127.0.0.1:4243/ --tls-ca-file "$CA" > "${LABEL}-tls.json"
```

Record blocks/s and p50/p99 for world, canvas and simulation in all three profiles with timing disabled. The 10 ms delay starts after validating a complete reply. It counts toward wall time and falls outside the per-request latency sample. Use the [paired stage timings](REQUEST_LATENCY.md#paced-handoff-pairs) and a separate socket trace to attribute the handoff costs.

```bash
jq -r '.results[] | [input_filename, .test, .throughput_blocks_s, .latency_ms.p50, .latency_ms.p99] | @tsv' \
  "${LABEL}-plain.json" "${LABEL}-paced.json" "${LABEL}-tls.json"
```

### Socket traces and feed delivery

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

### Plain TCP handoff comparison

Release builds at `0036448d` and `995dffb8` ran three alternating external-server pairs on an AMD Ryzen 5 4600H with Linux and GCC 15. Each run used 50 workers, 50 clients and pipeline depth one. These are the ranges across the three runs. Latency is in µs and throughput is in millions of blocks/s. The paced runs used a 10 ms reply-to-request gap.

| Profile | Workload | Blocks/s, millions, baseline → direct | p50 µs, baseline → direct | p99 µs, baseline → direct |
| --- | --- | ---: | ---: | ---: |
| Paced | world | 0.323–0.326 → 0.325–0.325 | 100.2–102.5 → 146.0–151.6 | 484.3–510.2 → 619.6–653.1 |
| Paced | canvas | 0.999–1.000 → 0.996–0.996 | 111.0–114.1 → 162.7–167.6 | 548.0–569.6 → 637.6–650.9 |
| Paced | simulation | 1.242–1.243 → 1.234–1.235 | 118.0–118.8 → 195.3–196.0 | 553.5–563.8 → 768.5–800.2 |
| Plain | world | 7.72–7.96 → 7.16–7.76 | 114.7–128.2 → 86.8–143.7 | 1327.1–1497.1 → 1233.8–1898.8 |
| Plain | canvas | 24.69–25.33 → 23.62–25.35 | 188.9–226.4 → 204.1–228.5 | 1553.4–1923.1 → 1460.8–2640.4 |
| Plain | simulation | 29.40–32.90 → 31.03–31.56 | 201.4–223.8 → 177.7–225.7 | 1149.0–1780.4 → 1370.4–1771.8 |
| TLS 1.3 | world | 5.41–5.62 → 5.24–5.69 | 205.4–235.9 → 210.8–231.4 | 1785.1–2788.9 → 1880.6–2693.7 |
| TLS 1.3 | canvas | 15.73–16.14 → 13.79–16.89 | 317.2–335.5 → 328.1–403.1 | 2632.0–2986.8 → 2512.2–3759.7 |
| TLS 1.3 | simulation | 19.93–20.83 → 20.02–20.72 | 325.7–378.0 → 335.3–383.1 | 1891.8–2628.8 → 2368.2–2524.2 |

Direct dispatch reduced paced world p50 from about 159 µs on the preceding main build to about 150 µs. The external pairs did not collect stage timestamps. On `0036448d`, a worker can wait in its private poll after the bounded receive and then read, parse and execute on the same thread. The direct path uses `IdleIo` to read and frame the request and a separate worker to execute it. The return to the shared poller follows reply delivery and will usually fall inside the pace gap. Source inspection identifies these differences. It cannot assign their wall-clock costs.

### One-connection stage comparison

Use one measured connection and 50 server workers to expose the cost of the two ownership paths with sparse traffic. Use a fresh plain external server for every benchmark invocation using the [server command above](#depth-one-handoff-pairs) and the same current driver. Use Release binaries with debug information for the trace. Capture the runs in alternation. Keep the 50-client external throughput runs separate from the traces.

```bash
one=(--server-mode external --create-default --uri chunk://127.0.0.1:4242/
     --clients 1 --pipeline 1 --requests 500 --request-gap-ms 10 --keyspace 512
     --seed 1337 --io-timeout-ms 5000 --log-level error --output json)
"$BENCH" "${one[@]}" --tests "$TEST" > "${LABEL}-${TEST}-one.json"
```

`0036448d` predates `--request-timing`. For the historical pair, use the same Linux trace boundaries on both builds. Install executable-specific userspace probes with `perf probe` using the debug line table for each build. For example, `perf probe -x "$SERVER" --add 'chunkdb_paced:execute=ExecutePlanned@engine.cpp'` marks engine entry. Use its return probe or the first source instruction after the call for engine return. Select the remaining userspace locations by the boundaries below. `perf probe -x "$SERVER" --line 'Parse@server_idle.cpp'` lists probeable parser lines. The line numbers below are for the historical build. Use a distinct trace group or remove the comparison probes between server builds.

| Interval | Historical boundary | Direct-dispatch boundary |
| --- | --- | --- |
| Readiness return → read | Worker socket `poll` return with input readiness → first read attempt. The historical waiter checks yield, KILL and its deadline before `IdleIo::Read` (`server_connection.cpp:409,416,423,259`). | Shared `epoll_wait` return with input readiness → `IdleIo::Read` entry on that connection. |
| Receive → parsed | First positive application `recvfrom` return → immediately before `AdmitUserStatement` (`server_idle.cpp:527–528`). | Same receive boundary → the same admission boundary in `IdleIo::Parse`. Also record active framing and payload-credit wait separately in the sampled trace. |
| Dispatch and worker wake | For a kept request there is no application dispatch. Pair the socket wake with the first scheduling of the poll waiter instead. | `worker_queued` publication in `DispatchClient` → `worker.holding` set after the pending mutex is released in `RunWorker`. Use the worker’s scheduler wake and first switch onto a CPU for the kernel part. Statement start has its own endpoint. |
| Execution and write | `ExecutePlanned` entry → return → first positive reply `sendto` return. | Same engine and application-socket boundaries. |
| After the reply | First positive send return → last fragment sent → the retained worker returns to its private socket poll. If the worker hands the socket back, identify the publish and re-arm separately. | First positive send return → reply drained in `IdleIo::Write` → quiet connection added to `incoming_` → `IdleIo` completes `Set` for input interest. |

For each named source probe, pass the printed event name to `perf record` through `probe_events`. The syscall and scheduling trace uses the same monotonic clock as the userspace events.

```bash
sudo perf record -a --clockid mono -o "${LABEL}-${TEST}.perf" "${probe_events[@]}" \
  -e sched:sched_waking -e sched:sched_switch \
  -e syscalls:sys_enter_poll -e syscalls:sys_exit_poll \
  -e syscalls:sys_enter_epoll_wait -e syscalls:sys_exit_epoll_wait \
  -e syscalls:sys_enter_epoll_ctl -e syscalls:sys_exit_epoll_ctl \
  -e syscalls:sys_enter_recvfrom -e syscalls:sys_exit_recvfrom \
  -e syscalls:sys_enter_sendto -e syscalls:sys_exit_sendto \
  -- "$BENCH" "${one[@]}" --tests "$TEST" > "${LABEL}-${TEST}-traced.json"
sudo perf script --ns -i "${LABEL}-${TEST}.perf" > "${LABEL}-${TEST}-events.txt"
```

Pair events by server TID, the measured connection’s socket descriptor and request order. Exclude login, fill, wake sockets and failed receives. A thread already running at publication has no separate scheduler wake sample. For a retained request leave the application dispatch interval empty. Report each stage’s sample count and p50/p99, and compare the hand-back intervals with the next client send. Corroborate the direct-path userspace boundaries with `--request-timing` in a separate [spawn run](REQUEST_LATENCY.md#paced-handoff-pairs) using `--clients 1`. Stage results for the historical pair remain pending.

### General depth-one budget

The depth-one budget benchmark compared Release builds at `a3bcae2e` and `25c6fa28` on a Ryzen 5 4600H (6 cores, 12 threads, 30.22 GiB), Linux 7.0.0-43 x86-64. It used ten alternating runs per build, no watches, a 5000 ms I/O timeout, and 16 × 16 chunks. The relaxed profile used four clients and workers, 200,000 requests per run and a 2048-block keyspace per axis. The fsync-WAL profile used 16 clients and workers, 5,000 requests per run and a 256-block keyspace per axis. The table reports medians across runs.

| Profile | Workload | Blocks/s before → after | p50 ms before → after | p99 ms before → after |
| --- | --- | ---: | ---: | ---: |
| relaxed | world | 3,839,333 → 3,785,127 | 0.049 → 0.049 | 0.139 → 0.138 |
| relaxed | canvas | 9,691,589 → 9,829,223 | 0.052 → 0.052 | 0.192 → 0.190 |
| relaxed | simulation | 12,997,803 → 13,026,413 | 0.053 → 0.052 | 0.157 → 0.159 |
| fsync-WAL | world | 481,495 → 468,130 | 2.291 → 2.292 | 5.875 → 6.379 |
| fsync-WAL | canvas | 1,321,115 → 1,307,592 | 2.431 → 2.431 | 4.987 → 5.047 |
| fsync-WAL | simulation | 2,953,498 → 3,009,926 | 0.436 → 0.427 | 3.564 → 3.495 |

This budget window spans multiple changes and ends before the listener patch. Candidate pairs for the listener, backup and burst-gathering changes remain pending.
