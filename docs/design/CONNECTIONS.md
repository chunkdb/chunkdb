# Connections and statement admission

This note defines the ownership and cancellation invariants for #137.
The [concurrency rules](CONCURRENCY.md) and [durability contract](../DURABILITY_CONTRACT.md) continue to govern irreversible publication.

## Ownership

Each connection owns its socket, TLS state, input buffer, session and transaction independently of any worker stack.
Exactly one owner may access its socket or TLS object at a time.
The listener thread polls its nonblocking listener and a shutdown wake channel. The listener owns the descriptor through shutdown and uses the wake channel alone during the 250 ms accept-error backoff. A resource error in the poll itself uses a stop-aware 250 ms wait, and publishing the stop state wakes the listener before statement collection.
An I/O owner handles idle sockets, partial input, TLS handshakes, authentication replies and output readiness.
The I/O owner keeps socket interest registered with epoll on Linux and kqueue on macOS and FreeBSD, and reuses a poll array elsewhere.
It serves connections with readiness events, due deadlines, buffered input or a state change, and retries connections waiting for queue space or line credit when it wakes.
The heap holds only the earliest deadline for each connection, and the portable poll array is still scanned on each wait.
A connection waiting for nothing on its socket (queued for a worker, waiting for credit, or holding a delayed login reply) leaves the poller until its interest returns.
The socket is removed from the readiness poller before a handoff to a worker or the feed owner.
A statement worker receives a fully framed request and returns the resulting output continuation.
For plain TCP, the I/O owner assigns that request to a parked statement worker when one is available. Otherwise the request enters the bounded FIFO. A worker parked for an assignment holds no socket. The assigned statement still races cancellation and timeout at statement start, just like a statement in the FIFO.
Buffered complete requests retain their worker while bounded input and output credit remains available.
After a reply, a plain POSIX worker may make one blocking receive with a 2 ms socket timeout while no queued request needs it. It keeps the socket in that mode only while it owns the connection. KILL, shutdown and queued work published after the receive starts can take effect when it returns, subject to kernel timer rounding or the one statement just received.
After an empty plain POSIX receive, or after a plain Windows reply with no buffered input, a worker can poll the socket and its private wake channel once if free workers outnumber queued requests. The plain wait ends within the remaining part of a 16 ms window measured from the pre-send reply timestamp, or at the earlier idle deadline. A TLS worker uses the existing 2 ms poll on its nonblocking socket. Dispatch wakes enough private waiters to cover queued work. KILL wakes the target waiter and shutdown wakes them all.
On timeout, yield, or when more bytes or credit are needed, the worker returns the socket to `IdleIo` in nonblocking mode. On the first service of a quiet worker handoff whose idle deadline is already due, `IdleIo` probes for input before closing. After registration it uses the readiness reported by the poll, so a timer-only wake closes an idle connection even if bytes arrive before deadline service.
Worker sends are nonblocking, including on POSIX sockets kept for a brief receive. An unfinished ordinary reply continues on `IdleIo` with its cursor, output credit and progress deadline.
BACKUP STREAM holds a statement worker through the consistency cut, staging and validation. During preparation `IdleIo` monitors peer input without using the socket to read or write. The worker hands the prepared stream and its input registration to `IdleIo`, which owns all writes and monitors input through terminal admission or failure cleanup. It also checks the nonblocking receive queue and buffered TLS input before admitting the terminal frame or returning an error before the first frame.
The backup producer thread reads one fragment after the previous buffer drains and returns to its job queue. The catalog admits one backup at a time and keeps the staging lease until success or teardown. The prepared source retains the statement and shutdown cancellation callbacks. Only an encoded buffer ready to send has an output progress deadline. A blocked buffer keeps its cursor and the statement's 65536-byte output reservation. On a write timeout the I/O owner queues cleanup before submitting the diagnostic to the deferred logger.
For [gathered point replies](REQUEST_IO.md#reply-gathering), `IdleIo` can temporarily write an earlier output prefix while the worker admits or runs a statement. The worker keeps session ownership and does no socket I/O during the loan. The prefix lock serializes write attempts, transport failure, and permission to start the successor. The worker acquires that lock with the connection record unlocked. Reclamation names the specific registration and can wait for the I/O owner to remove it before the worker can use or close the socket. A decision-entered reply drains before another request starts.
Ownership transfers publish state before waking the receiving owner.
Returned credit wakes the I/O owner only after a refused reservation.
A worker wakes the I/O owner after taking a queued request only when a dispatch was refused for queue space since the previous one.
The receiving owner drains wake notifications before scanning published state, so a coalesced wake cannot hide work; it reads the wake channel only after a wait reported it, and a later wake makes the next wait return at once.
Descriptors stay registered until the closing owner has finished every outstanding operation.
Queued work is discarded before execution on close; running pre-decision work accepts cancellation, while decision-entered work completes before teardown.
The final owner releases transaction snapshots, private writes, history registrations, slot claims and authentication tickets exactly once after that completion.
Shutdown requests closure and wakes owners before joining them.
The peer can observe a socket shutdown before the closing owner tears down the session and removes it from the connection registry.

HELLO, AUTH and session-control requests have reserved admission independent of occupied statement workers.
Partial TLS records preserve the required read/write readiness and their absolute transport deadline. The I/O owner checks the PROXY and TLS phase deadlines before servicing readable handshake bytes.
A successful TLS read, handshake or completed reply can leave records buffered inside OpenSSL. The owner can attempt a read on that evidence. A read that returns `WANT_READ` or `WANT_WRITE` waits for the reported socket direction, including when OpenSSL still holds part of a record.
A pending TLS write pins both buffer and length across retries.
Failed-login delays and ban replies use scheduled deadlines and never sleep on a statement worker.
Per-connection and aggregate input/output bounds stop reading before accepting unbounded pipelines.
Framing plans inspect published schema and rights metadata without taking a table lease; execution revalidates them under its normal lease.
Before retaining parameter bodies, a request reserves its complete checked maximum payload against a shared byte budget without allocating that maximum.
Data framing has 2147483648 bytes of credit and session controls after login have a separate 16777216-byte reserve.
Requests before login have their own 16777216-byte reserve: each kept frame is charged the length its header gives when the header arrives, a drained frame is not charged, and a header the reserve cannot hold receives `BUSY reason=input_budget` and closes instead of waiting.
The reservation is the smaller of the sum of checked frame maxima and the statement-wide bound, with separately bounded opaque frames.
Admission refuses an individual request exceeding its pool instead of waiting for credit it can never obtain.
Ready requests wait in FIFO order for credit and reconsider admission on returned credit, a queue-head change or an absolute transport deadline.
The wait suspends the request's frame deadline, which restarts when its credit is granted; after `--client-io-timeout-ms` of waiting it receives `BUSY reason=input_budget` and closes, because its unread frames follow the line.
Removing a cancelled or closed waiter immediately pumps its successor even when the removed waiter held no credit.
Reserving a complete request prevents multiple incomplete bodies from exhausting all credit while each waits for another frame.
Credits remain charged while a worker owns the parameters and are released once on completion, refusal or final close.
A worker keeps the connection's data line credit and ordinary 65536-byte reply reservation for buffered requests or the brief receive. It returns both when it hands the connection back with no reply or line in progress.
Request-line buffers obey their negotiated line bound and a separate aggregate byte bound; reserved control capacity remains available while data framing is paused.
Unclassified request lines use reserved line credit, so data-only credit cannot prevent receiving a new HELLO or control line.
Lines read before login use a separate 16777216-byte line reserve, so unfinished logins cannot take the line credit of logged-in connections.
Before login a line and a kept frame take at most 8192 bytes, so each unfinished login holds at most 12288 bytes of line credit and under 10 KiB of frame credit: the reserves hold more than a thousand unfinished logins.
An idle connection on the I/O owner holds no line credit: a read that buffers nothing returns the credit it took, and a writable reply is not taken for input.
Replies charge their retained immutable state and encoded buffers against 2147483648 bytes of shared output credit.
Authentication, error and control replies use a separate 16777216-byte output reserve, and SHOW CONNECTIONS listings another of the same size, so slow readers of listings cannot hold the reserve that logins and refusals are answered from.
Execution reserves a checked conservative state, schema and encoding bound before collecting a large result snapshot.
Every statement reserves its bounded ordinary reply before execution and may upgrade that reservation before large snapshot capture or backup publication.
Credit refusal before execution returns BUSY; a reply lost after an irreversible decision closes the connection as an ambiguous outcome instead of claiming a retryable refusal.
The connection retains that reservation through the final encoded buffer even when the continuation has already finished.
SHOW CONNECTIONS builds its listing on the I/O owner, one at a time and within its response ceiling, then reserves the listing's encoded size from the listing reserve for its write; a listing that reserve cannot hold receives `BUSY reason=reply_budget` instead.
An ordinary result that cannot obtain output credit refuses snapshot capture and returns BUSY before any response byte.
Unclassified and reserved control line limits grow only when a larger configured per-line limit requires it.

## Cancellation and deadlines

A statement progresses through queued, running, decision-entered and completed states.
Cancellation, timeout and irreversible decision admission arbitrate under the same statement state lock.
Only queued or running work can accept cancellation.
Every durable mutation checks cancellation before its first irreversible decision under the locks protecting that decision.
`CANCELLED` and statement `TIMEOUT` mean that the statement did not apply.
Decision-entered work completes with its real result, including existing ambiguous-outcome errors.
No cancellation check follows an irreversible decision merely to replace its result.
Read-only work checks cancellation at bounded traversal and lock-admission boundaries.
Chunk admission keeps explicit reader, exclusive-owner and queued-writer state under one mutex and waits on a stop-aware condition.
An uncontended acquisition checks that state before registering any stop callback; queued writers prevent new readers from overtaking them.
Wait registration, predicate evaluation and ownership release share that mutex, so sleeping cannot lose a release notification or depend on a spurious native try-lock failure.
A release notifies only while a thread waits; that count changes under the same mutex.
A statement waiting for a background checkpoint to release a chunk's files uses the same stop for that wait and for retaking the chunk lock after it.
Statement admission uses cancellable overloads and adopts ownership only after checking the accepted stop; cancellation releases any concurrently acquired ownership before returning a not-applied result.
Cleanup and background paths keep uncancellable lock operations, and the Windows serial-reader configuration continues to exclude simultaneous readers.
Cancelling one request never carries over to the next request on that connection.

`--statement-timeout-ms` defaults to zero, which disables the timeout.
HELLO `statement_timeout_ms` overrides the default, including explicit zero.
Its checked monotonic interval starts when a complete request is admitted and includes queue wait.
An unprocessed statement deadline stays in the I/O poll timeout calculation even if it expires after the cancellation scan.
Handshake, partial-input and output deadlines remain independent transport deadlines.
Input-credit timeout logs identify the requested byte count. A parameter deadline log names the current frame and whether its header, body or terminator was incomplete. It counts announced and consumed body bytes across the request and reports bytes still buffered outside the decoder.
Large replies validate their total bound before their first byte and encode bounded continuations after releasing storage locks.
A reply continuation owns immutable chunk state, schema and projection until its final byte; no borrowed mutable storage spans survive lock release.
Output progress resets the progress deadline; stalled output closes the connection.
A lost connection after a commit can still leave the outcome unknown to its client.

## Clock reads

A monotonic clock read can cost more than a microsecond where the kernel has no fast clock source. These counts apply to the retained-worker path on plain POSIX, with a complete request arriving within the bounded receive.
The read that buffers a request's first bytes takes one, and the Parse that follows it starts the line and frame deadlines and the statement admission time from it, since parsing does not wait.
The worker takes one more after execution. It starts the output deadline and, when the first nonblocking send finishes the reply, starts the idle deadline from that same reading.
The bounded receive uses that reading and leaves room for twice its configured 2 ms interval before the idle deadline, including kernel timer rounding.
Checking an in-flight frame on read readiness, a held-back reply, an unfinished reply's progress deadline, and the I/O owner's tracking of a statement deadline can add reads.
For a request on a kept plain connection that arrives whole within the bounded receive, the transport reads the clock this often; execution adds the same two reads (start time and reply metrics) on both, and a configured slow-statement log one more.

| Request | main | before (2f010ef3) | now |
| --- | --- | --- | --- |
| GET BLOCK, GET AREA, SET BLOCK without frames | 3 | 5 | 2 |
| SET CHUNK and other requests with n parameter frames | 3 + 3n | 6 | 2 |
| either, with a statement timeout (worker only) | no timeout | +1 | +0 |

Main reads once when the line's first bytes arrive, once per frame header, body and terminator, once for the write deadline and once before its first send.
Before, the worker read once for the first bytes, once when the line ended, once when frames ended, once for the output deadline, once when the reply finished and once before the bounded receive.
Requests on the shared I/O owner use its normal readiness and deadline bookkeeping. See [request I/O costs](REQUEST_IO.md#costs).

## Session controls

`SHOW CONNECTIONS` returns bounded entries with exact connection ids, user, peer, state, statement verb and the progress a running statement reports.
The listing either returns every authorized entry within the response bound or returns an explicit limit error before output; it never silently truncates.
A user sees and controls only sessions from the same live user incarnation; MONITOR may inspect all sessions, and ADMIN on `*` may inspect and control all sessions.
Names alone do not identify an incarnation after DROP and CREATE.
Authorization uses currently published rights at control admission.
`CANCEL id` returns `{cancelled: bool}`; missing, idle and decision-entered targets return false.
`KILL CONNECTION id` returns `{killed: bool}` and requests closure without discarding a decision-entered result.
Self-CANCEL returns false and self-KILL sends its control reply before closing.
KILL discards a pending read-only reply and releases its retained state immediately; only an irreversible outcome and the self-KILL acknowledgement retain output ownership until their reply ends.
WATCH has completed its initiating statement, so CANCEL returns false and KILL uses the existing accepted-ACK teardown.
A slot takeover enters its irreversible decision before publishing its ownership reservation, because that reservation changes how the old owner can return its connection.
Kill, cancel and feature activation emit audit events without statement parameters or credentials.

## User limits

`ALTER USER u LIMIT max_connections = n, statements_per_sec = n` accepts either key once and rejects unknown, duplicate or invalid keys before publication.
Zero disables a limit and the maximum accepted rate is 65536 statements per second.
Each user incarnation owns its authenticated connection count and rate history under a separate lock.
Authentication rechecks the same live incarnation and verifier generation before taking one connection ticket; removing or replacing a verifier, or changing the channel binding requirement, advances that generation, and ADD VERIFIER does not.
Every ticket is released exactly once, including failed final HELLO output and user deletion.
Lowering a connection limit preserves existing connections and refuses new admissions until below the limit.
A rolling one-second rate window retains unexpired admissions when a limit is lowered.
CANCEL, KILL and ROLLBACK are exempt so rate limiting cannot prevent stopping work.
A refusal consumes the complete request, returns `RATE_LIMITED` with a reason and checked `retry_after_ms`, and preserves transaction state.

The checked users record appends mandatory little-endian `max_connections:u64` and `statements_per_sec:u64` to each user before the whole-file checksum.
Earlier development users layouts are refused before permission or recovery bookkeeping changes.
All writers validate field widths, verifiers, rights and limits before replacing a users file.
Backup, restore, migrations, verification and offline password reset use that same codec.

## Verification

Deterministic ownership hooks cover worker release, cancellation/decision arbitration, output authorization and descriptor teardown.
Regression tests prove both sides of every cancellation boundary and reopen durable state after failure.
Raw and TLS tests fill statement workers while new HELLO and control requests complete, exercise partial records and pipelined parameters, and close idle transactions on shutdown.
Idle handoff tests cover a queued request, cancellation, KILL, shutdown, an already-due idle deadline with readable input, partial lines and returned credit. Buffered statement tests cover timeouts before publication.
Plain POSIX tests hold the worker just before its bounded receive while a request is queued, the connection is killed or the server stops. They also check socket mode and timeouts before and after handoff. Plain and TLS tests send a framed request byte by byte and limit each reply write to one byte. Handoff tests withhold readiness after a real reply byte and check that a second connection can get its reply before the slow connection's output deadline. The bounded TLS BIO test exercises record backpressure and retry state.
TLS 1.3 tests arm a worker's readiness wait on an empty socket. One sends two requests in one record and checks ordered replies without redispatch. The other leaves the first connection silent and checks that a second client's queued work wakes the only worker. The TLS BIO suite checks that a fully buffered second record progresses after a reply with no readable bytes at the BIO. When the second record is incomplete, the test checks that `WANT_READ` clears the ready hint until the last byte arrives.
Listener tests cover stale readiness, stop before statement collection, and recovery from a poll resource failure with an established session. A TLS test holds a valid Finished flight until the handshake deadline is due. Plain and TLS request tests buffer an 8193-byte frame's prefix behind an ordinary worker-owned request, send its body across the 4096-byte receive boundaries, serve another client with the only worker before the final LF, and verify the stored payload and following pipelined reply.
Large-reply tests check exact framing, bounded encoded buffers, limit refusal before output and progress deadlines.
The largest conditional chunk write test splits the command line, frame header, body and terminator at confirmed read registrations. Its stall diagnostics pair client byte progress with the latest incomplete frame, credit disposition, parse, execution and first-reply-byte observations. Each pause after renewed upload progress can report a fresh socket snapshot.
Backup protocol tests cover a stalled stream with a single statement worker, the input guard before the terminal decision, and staging cleanup after cancellation, peer loss and server stop. They run over plain sockets and over TLS when enabled.
Paused output races concurrent writes and ALTER to prove a fixed reply snapshot and bound.
KILL and shutdown tests cover idle transactions and each COMMIT decision phase, verifying history and slot release without undoing a committed decision.
An oversized session listing must explicitly refuse instead of hiding entries.
User tests cover drop/recreate during authentication, admission races, rate-window boundaries, unchanged limits and exact ticket release.
The complete platform suites and independent review precede review readiness.
Hot-path budgets use paired runs and same-window noise controls on the measurement server, with scheduling and enabled-limit costs measured separately.
See the [depth-one plain, paced and TLS pairs](REQUEST_IO.md#depth-one-handoff-pairs) for the handoff measurements.
