# Depth-one request latency

This note describes where one request at a time spends its time in the current server, and how to measure it with `chunkdb_server_bench`.

## A kept connection

A plain TCP client that sends the next request soon after the last reply usually stays on one worker thread:

1. The client sends the line.
2. The worker is in a bounded receive of 2 ms on that socket. It wakes, parses the line and admits the statement.
3. The same worker takes the table lease, executes and builds the reply. See the [read](READ_PATH_COSTS.md) and [write](SET_BLOCK_WRITE_PATH.md) paths.
4. The same worker sends the reply and goes back to the receive.

This takes four socket calls in total, two on each end, and no handoff between server threads. The two waits for a socket wake are the largest part of the time on an idle machine.

## When a request takes longer

- **Handoff.** A quiet connection returns to the I/O owner. The next request then needs a poller registration, framing on the I/O owner and a wake of a worker. [Request I/O](REQUEST_IO.md#costs) lists the steps.
- **Queue.** When all workers are busy, complete statements wait in a FIFO.
- **Chunk lock.** A writer waits for another writer or for readers of the same chunk.
- **WAL.** A full relaxed batch is appended before the reply. That write can block when the system has much dirty data. A synced write waits for its sync or for its group in the shared log.
- **Revision range.** A writer waits for a synced file only when the reserved range of revisions is used up.
- **Checkpoint backlog.** A write to a chunk waits when its queued checkpoint is four intervals behind. With `--foreground-relaxed-checkpoints` the writer runs the checkpoint itself.
- **Cold chunk.** The first use of a chunk reads its image and WAL. A full cache can also flush the WAL of the chunk it evicts.
- **Exclusive table work.** ALTER, DROP, SWAP and similar statements hold table admission while they change files.

## Collect stage timings

```sh
chunkdb_server_bench --server-mode spawn --port 0 --tests world,canvas,simulation \
  --durability-mode relaxed --clients 4 --server-workers 4 --pipeline 1 --requests 200000 \
  --keyspace 2048 --io-timeout-ms 5000 --log-level error \
  --request-timing 64 --system-stats --report-cpu --output json
```

`--request-timing N` samples one request in N for each client. It needs spawn mode and pipeline depth 1. Compare builds without it, and use it only to explain a result.
The report gives the sample count, p50, p99 and maximum in microseconds. A stage without samples reports only its count. Percentiles of stages do not add up to the percentile of the request.

| Stage | Interval |
| --- | --- |
| `client_send_to_server_recv_return`, `client_send_to_server_poll_ready` | Client send to the first server receive, or to the poller result |
| `server_recv_return_to_parsed`, `server_poll_ready_to_parsed` | Input to a complete request line and its frames |
| `server_parsed_to_execution` | Admission, dispatch and output reservation |
| `server_execution` | CQL parse, storage, reply encoding and metrics |
| `server_reply_built_to_write_return` | Reply built to the first send that made progress |
| `server_write_return_to_client_first_byte` | Send return to the client's first receive. It can be negative. |
| `client_send_to_first_byte`, `client_send_to_validation` | The whole request, to the first byte or to the checked reply |
| `client_send_syscalls`, `client_send_return_to_validation` | The two parts of `client_send_to_validation`. The second matches `latency_ms`. |
| `server_reply_built_to_first_send`, `server_successful_send_syscall` | The two parts of a reply that one send completes |

A request that goes through the I/O owner has more stages:

| Stage | Interval |
| --- | --- |
| `server_poll_ready_to_read_begin`, `server_read_begin_to_recv_return`, `server_poll_recv_return_to_parsed` | Poller result to parsed input |
| `server_framing` | Time in the parser, without the waits between reads |
| `server_payload_credit_wait` | Wait for parameter credit |
| `server_poller_register`, `server_poller_unregister` | Time to change the poller registration |
| `server_parsed_to_unregister_begin`, `server_handoff_unregister_call`, `server_unregister_to_dispatch` | Handoff from the I/O owner |
| `server_direct_dispatch_to_worker_start`, `server_fifo_dispatch_to_worker_start` | Dispatch to a started statement |
| `server_dispatch_to_worker_take`, `server_worker_take_to_statement_start`, `server_worker_start_to_execution` | The same interval in smaller parts |
| `server_first_write_to_reply_drained`, `server_reply_drained_to_handback`, `server_handback_to_input_armed` | After the reply, until the poller watches the socket again |

If a client fails, stderr shows the stages collected so far and the timestamps of the incomplete request.
For requests of 100 ms or more, `slow_request_storage` splits the execution time into storage waits. See the [relaxed world latency budget](../../bench/README.md#relaxed-world-latency-budget).

## Paced handoff pairs

A pause between requests makes the server hand the connection back and dispatch the next request. This pair compares direct dispatch to a parked worker with the shared queue:

```sh
trace=(--server-mode spawn --port 0 --tests world,canvas,simulation
       --clients 50 --server-workers 50 --requests 200000 --pipeline 1
       --keyspace 512 --seed 1337 --request-gap-ms 10 --durability-mode relaxed
       --io-timeout-ms 5000 --log-level error --request-timing 64 --output json)
chunkdb_server_bench "${trace[@]}" --request-timing-fifo > fifo.json
chunkdb_server_bench "${trace[@]}" > direct.json
jq -r '.results[] | .test as $test | .request_stages | to_entries[] |
       [input_filename, $test, .key, .value.samples, .value.p50_us, .value.p99_us] | @tsv' fifo.json direct.json
```

## Receive spin experiment

`--worker-recv-spin-us N` lets a worker probe a plain POSIX socket for up to N microseconds, at most 200, before it blocks. It is off by default because it uses CPU time while it waits.

A connection qualifies after two reads in a row arrive within the bound. The spin stops for queued work, KILL and shutdown. TLS connections, open transactions and watches do not spin.

At `3a3df608`, 4 clients and 4 workers over loopback, 200,000 requests, relaxed mode, AMD Ryzen 5 4600H, Linux, GCC 15.2 Release, median of three runs:

| Workload | Spin | Requests/s | p50 µs | p99 µs | Process CPU s |
| --- | ---: | ---: | ---: | ---: | ---: |
| set | 0 | 57,402 | 48.5 | 102.2 | 13.56 |
| set | 50 | 67,084 | 39.4 | 101.5 | 16.42 |
| get | 0 | 65,345 | 42.9 | 69.3 | 11.88 |
| get | 50 | 75,599 | 34.7 | 61.8 | 15.08 |
| world | 0 | 57,386 | 48.4 | 103.4 | 13.61 |
| world | 50 | 66,669 | 39.5 | 95.3 | 16.58 |

In the benchmark, `--server-recv-spin-us` and `--client-recv-spin-us` set the two ends.
