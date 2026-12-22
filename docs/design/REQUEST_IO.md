# Request I/O

This note describes how the server polls, reads, dispatches and answers connections, and what each step costs.
[Connections](CONNECTIONS.md) gives the rules for ownership, admission, cancellation and deadlines. [Request latency](REQUEST_LATENCY.md) shows how to time the stages.

## Threads

| Thread | Work |
| --- | --- |
| Listener | Waits on the listening socket and a wake channel, configures each accepted socket and passes it on. After an accept error it waits 250 ms. ([source](../../src/server.cpp#L260)) |
| `IdleIo` | Owns quiet connections, partial requests, PROXY headers, TLS handshakes, logins and unfinished replies. It uses epoll on Linux, kqueue on macOS and FreeBSD, and `poll` or `WSAPoll` elsewhere. ([source](../../src/server_idle.cpp#L1544)) |
| Statement workers | Execute complete statements. The count is `--workers`. ([source](../../src/server_connection.cpp#L553)) |
| Index builder | Runs one CREATE INDEX and keeps one more waiting. |
| Backup producer | Reads one fragment of BACKUP STREAM at a time. `IdleIo` writes it. |
| `FeedIo` | Owns the sockets of watches after the WATCH reply. |

## Dispatch

`IdleIo` removes a ready socket from the poller before it hands the connection over.
A plain request goes straight to the worker that parked last. If no worker is parked, or the connection uses TLS, the request enters a bounded FIFO.
A full FIFO keeps the request with `IdleIo` until a place is free. HELLO and session controls do not use the FIFO.

A read takes at most 4096 bytes and can hold several requests. They run in order.
A request with large parameters returns to `IdleIo` between reads, so a slow upload does not hold a worker. Its payload credit covers all its frames before the first body is kept.

## After a reply

A worker tries to keep a connection that is likely to send again:

| Connection | Wait on the worker |
| --- | --- |
| Plain, POSIX | A blocking receive of up to 2 ms. Then one poll, if free workers outnumber queued requests. Both together end 16 ms after the reply. |
| Plain, Windows | One poll within the same 16 ms, under the same condition. |
| TLS | One poll of up to 2 ms. Data that OpenSSL already holds is read without a poll. |

A single-worker server skips the poll on plain connections. Queued work, KILL and shutdown wake a polling worker.
A connection that stays quiet returns to `IdleIo`.

`--worker-recv-spin-us` adds a short [spin](REQUEST_LATENCY.md#receive-spin-experiment) before the wait. It is off by default.

## Sending

A worker makes one nonblocking attempt to send up to 65536 bytes. TLS sends one record of up to 16384 bytes per call and repeats a blocked call with the same bytes.
`IdleIo` sends the rest. Each successful write restarts the progress deadline, `--client-io-timeout-ms`.
Large replies are encoded in slices of 65536 bytes after all storage locks are released.

## Reply gathering

A worker can send several small replies of one pipeline together. It does so only when all of these hold:

- the server runs with `--auth none`, and slow-statement logging and the statement timeout are off;
- the connection has no open transaction;
- the next complete request is already in the input buffer and is PING, or GET BLOCK, SET BLOCK or DELETE BLOCK without parameters.

A group holds at most 16 replies and 4096 bytes. All groups share 16777216 bytes. When that is used up, replies are sent one by one.

A reply that entered its statement decision ends the group, so changing writes send their replies separately.
If the next request takes long, `IdleIo` sends the waiting replies 2 ms after the first was ready, or after half the output interval if that is shorter.
If a send fails, no later request of the pipeline starts.

## Sparse block batches

GET BLOCKS with a point list reads up to 1024 blocks with one lease and one projection. Each point takes its chunk lock on its own, so only a transaction gives all points one snapshot.
SET CHUNK BLOCKS applies up to 1024 edits to a private copy under the chunk's exclusive lock and writes one frame.
For four u8 rows with WITH SCHEMA, the batch needs one statement and 44 reply bytes, and four single reads need four statements and 64 reply bytes.

## Costs

1. A plain request on a kept worker takes one receive, one send and two clock reads for the transport. It takes no poller call and no queue lock.
2. A poll on a worker adds one poll call and two short locks of the pending queue.
3. A handoff through `IdleIo` adds the poller registration and removal, a wake of the I/O owner, three credit reservations and a wake of a worker.
4. A read takes one system call per 4096 bytes.
5. Where the server uses `poll` or `WSAPoll`, each wait scans every registered socket.
6. A publication wakes `FeedIo` once for several changes. `FeedIo` then checks the watches of that table for output.
7. A plain watch socket sends up to 64 frames per call, and a slot watch up to 256.

## Method

`chunkdb_server_bench` reports requests/s, blocks/s, p50 and p99. Build both sides in Release with the same benchmark sources, and alternate them on one machine.

```sh
tests=ping,set,get,world,canvas,simulation
chunkdb_server_bench --server-mode spawn --port 0 --tests "$tests" --clients 50 --server-workers 50 --requests 200000 --pipeline 1 --output json
chunkdb_server_bench --server-mode spawn --port 0 --tests "$tests" --clients 50 --server-workers 50 --requests 200000 --pipeline 16 --pipeline-burst --output json
chunkdb_server_bench --server-mode spawn --port 0 --tests "$tests" --clients 50 --server-workers 50 --requests 200000 --pipeline 16 --idle-connections 5000 --output json
```

The first run is the control for sequential requests. The second sends each pipeline in one buffer and measures gathering. The third holds 5000 silent connections and needs a descriptor limit above 10100.

For watches, add `--watch default:64 --watch-delivery measure --report-cpu`, or `--watch default:64:slots` for durable slots. See [watch delivery](WATCH_DELIVERY_RATE.md).

### Depth-one handoff pairs

Start a fresh server for each run, then run the same workload without a pause, with a 10 ms pause and over TLS:

```sh
chunkdb_server --data-dir "$(mktemp -d)" --listen-uri chunk://127.0.0.1:4242/ \
  --auth none --workers 50 --durability relaxed
```

```sh
workload=(--server-mode external --create-default --tests world,canvas,simulation
          --clients 50 --requests 200000 --pipeline 1 --keyspace 512 --seed 1337 --output json)
chunkdb_server_bench "${workload[@]}" --uri chunk://127.0.0.1:4242/ > plain.json
chunkdb_server_bench "${workload[@]}" --uri chunk://127.0.0.1:4242/ --request-gap-ms 10 > paced.json
chunkdb_server_bench "${workload[@]}" --uri chunks://127.0.0.1:4243/ --tls-ca-file "$CA" > tls.json
```

The third command needs a server with `--listen-uri chunks://127.0.0.1:4243/ --tls-cert "$CERT" --tls-key "$KEY"`. The certificate must name `127.0.0.1`.
The pause starts after a complete reply. It counts in the run time and not in the latency.
