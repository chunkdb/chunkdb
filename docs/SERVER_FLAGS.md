# Server flags

`chunkdb_server --help` (or `-h`) prints the accepted options.
`--background-maintenance`, `--foreground-relaxed-checkpoints`, `--shared-durability-log`, `--no-shared-durability-log`, `--read-only`, `--print-replication-genesis`, `--help` and `--convert-shared-durability-log` take no value. Other flags take the following argument as their value.
Numeric flags take decimal digits within their documented bounds and the range of the corresponding setting. Values must be positive unless a row permits zero. `--cache-max-bytes`, `--feed-total-bytes`, `--txn-history-total-bytes` and `--min-free-disk-bytes` accept 0 through 2^60.

## Connection and authentication

| Flag | Default | Meaning and bounds |
|---|---|---|
| `--host` | `127.0.0.1` | Bind address. |
| `--port` | `4242` | TCP port, 0–65535; 0 listens on a free port the system picks, which the `port` field of the INFO line `ready to accept connections` names. |
| `--listen-uri` | unset | `chunk://host:port/` or `chunks://host:port/`. Sets address, port and TLS at this point in argument order. The port defaults to 4242 within the URI and 0 picks a free port. Credentials are refused and the path is ignored. Enclose IPv6 literals in brackets, as in `chunk://[::1]:4242/`. |
| `--workers` | CPU thread count, or 4 | Concurrent execution of ordinary statements. I/O pollers handle handshakes, incomplete requests, and stalled ordinary and backup replies. A worker may continue with buffered requests. On a plaintext POSIX socket it can keep the connection it just answered for one receive with a 2 ms socket timeout before yielding to the poller when more input is needed. BACKUP STREAM uses a statement worker through preparation, then transfers the reply through the shared I/O poller. |
| `--worker-recv-spin-us` | `0` | On POSIX, spend up to 200 µs probing for input before blocking on an active plaintext connection. Two fast follow-up reads qualify it, and queued work takes priority. Spinning uses CPU while waiting. TLS, transactions and watch streams use their ordinary paths. Windows accepts zero. See [Performance measurement method](PERFORMANCE.md#measurement-method). |
| `--client-io-timeout-ms` | `5000` | 1–86400000 ms each for the PROXY header, the TLS handshake, HELLO and AUTH with all their parameter frames (after those two), each later request line (from its first byte), frame header (from the end of the line or the previous frame) and frame body, kept or drained (from the end of its header), not counting a wait for the server's input credit, which receives `BUSY reason=input_budget` and closes after this interval; reply writes close after this interval without output progress, and a slot watch sending any frame above its feed share is closed when no byte of its output is written for this long, where on TLS each completed record of up to 16 KiB counts. |
| `--idle-connection-timeout-ms` | `60000` | 1–86400000 ms between requests; before HELLO the smaller I/O/idle timeout applies. |
| `--statement-timeout-ms` | `0` | 0–86400000 ms from complete request admission through queue wait and cancellable execution; zero disables it and HELLO may override it. |
| `--max-pending-clients` | `1024` | Complete statements queued for ordinary workers. Statements of replication group peers go first and do not count against it. Additional ready statements wait for queue credit while HELLO and session controls remain available. Open sockets count against the operating system's descriptor limit. |
| `--max-handshakes-per-ip` | `64` | Concurrent connections from an IPv4 address or IPv6 /64 that have yet to authenticate. Excess connections close, with a BUSY reply on a plaintext listener. `0` disables the limit. |
| `--max-line-bytes` | `65536` | Request and frame header line limit including the terminator. Before authentication those lines and the `client_name` payload take at most 8192 bytes, or this limit when smaller. Other parameter payloads have their own bounds. |
| `--max-unparsed-parameter-bytes` | `1048576` | Payload bytes drained after a statement cannot parse or its parameter types cannot resolve; excess closes with PROTOCOL. |
| `--log-level` | `info` | `info`, `warn`, `error`. |
| `--auth` | `scram` | `scram` or `none`; `none` grants all rights and is intended for local development. |
| `--admin-user` | unset | First administrator's name, used only when no users exist. |
| `--admin-password-file` | unset | First administrator's password from the first line of this file. |
| `--auth-max-failures-per-connection` | `5` | 1–1000 failed HELLO or AUTH attempts that close a connection. |
| `--auth-ban-failures` | `5` | 0–1000000 failed logins from one source address that ban it; `0` disables bans. |
| `--auth-ban-ms` | `1000` | 1–86400000 ms a source address stays banned; when the ban ends, its failures are reset. |
| `--auth-channel-binding` | `allow` | `allow` or `require`; `require` refuses logins not bound to their TLS connection and needs `--auth scram` and a `chunks://` listener; see [Users and rights](USERS.md#channel-binding). |
| `--proxy-protocol` | `off` | `off` or `v2`; with `v2` every connection starts with a PROXY protocol v2 header. |
| `--audit-log` | unset | File receiving the audit log; see [Logs](#logs). |
| `--slow-statement-ms` | `0` | 0–86400000 ms; statements taking at least this long are logged at WARN; `0` logs none. |
| `--tls-cert` | unset | PEM certificate required by a `chunks://` listener. |
| `--tls-key` | unset | PEM private key required by a `chunks://` listener. |
| `--tls-min-version` | `1.2` | `1.2` or `1.3`: the lowest TLS version a `chunks://` listener accepts. |

The handshake limit bounds connections from one source before authentication finishes.
Raise --max-handshakes-per-ip when many clients share a network address and connect together.

On Linux and macOS, startup can lower the WAL stream and worker queue limits based on `RLIMIT_NOFILE`.
The worker queue limit counts statements. Open sockets count against the operating system's descriptor limit.
[CREATE INDEX](reference/tables/secondary-indexes.md#secondary-indexes) uses a dedicated worker and a separate queue with one waiting slot.
When the listener runs out of descriptors, it logs a warning and waits 250 ms before trying to accept again.
The next failure after a successful accept is logged again.
On Windows, the listening address and port are bound for exclusive use.

CHUNKDB_ADMIN_USER and CHUNKDB_ADMIN_PASSWORD supply the first administrator credentials.
Explicit corresponding flags take precedence.
A directory with no users needs both credentials unless `--auth none` is selected.
Existing users are loaded on later starts; bootstrap settings do not change their passwords.
Use [Users and rights](USERS.md) for password changes and offline recovery.

A source address is an IPv4 address or an IPv6 /64.
A successful login from a source address clears the failures of its own user name only.

## Replication group

| Flag | Default | Meaning |
|---|---|---|
| `--print-replication-genesis` | off | Take the exclusive writer lock on an initialized, stopped standalone directory, settle its catalog baseline if needed, print its genesis SHA-256, and exit. |
| `--replication-bootstrap` | unset | Path to the common bootstrap file. Supply with `--replication-member` on the first start. |
| `--replication-member` | unset | Local member ID from that file. Supply with `--replication-bootstrap`. |
| `--replication-elections` | `off` | Set to `on` to run elections and replicate membership changes. Requires the peer password file. Excludes pinned catch-up. |
| `--replication-sync-writes` | `off` | Set to `on` to take writes on the elected leader and acknowledge them once a majority has them durable. Requires elections. The first start with it changes the directory for good, and later starts need only elections. |
| `--replication-quorum-timeout-ms` | 5000 | The longest wait of a synchronous write for its chunks, and then for the majority, from 100 to 60000 milliseconds. |
| `--replication-log-retain-bytes` | 268435456 | Payload of applied log entries kept in memory and on disk for members that are away, at least 1048576. A member that missed more takes a copy of the leader's directory. The leader keeps up to twice this while another member reads one. |
| `--replication-catch-up-from` | unset | Fetch committed catalog and table changes or a snapshot from this roster member before serving reads. Supply with the catch-up term and peer password file. |
| `--replication-catch-up-term` | unset | Expected positive term of the source's committed end. Use `commit_term` from the source's `SHOW REPLICATION GROUP` reply. |
| `--replication-catch-up-timeout-ms` | 30000 | Deadline in milliseconds, from 1 to 3600000. Covers connection setup, login and the log. Each table piece and the final snapshot confirmation get it anew. |
| `--replication-catch-up-interval-ms` | unset | Repeat [catch-up while serving reads](reference/server/replication-group.md#keep-a-running-member-caught-up) after each interval of 1 to 3600000 milliseconds. Requires the source, term and password file. A failed round keeps the current cut in service and retries after a longer pause. |
| `--replication-peer-password-file` | unset | First line supplies the local roster user's SCRAM password for catch-up or elections. POSIX requires an owner-only file. |
| `--replication-peer-ca-file` | system trust store | CA certificates for TLS verification of peer endpoints. |
| `--convert-shared-durability-log` | off | With `--print-replication-genesis`, take an exclusive serving lease as well and convert existing shared-log tables to native WAL before printing the digest. Stop the writer and all independent readers first. Rerun with both flags if interrupted. |

Managed startup takes the exclusive writer lock, requires `--auth scram` and a `chunks://` listener with a valid certificate and key, and uses the existing user registry. Start without `--read-only`, multiple-process access, or WAL archiving. The server validates TLS before publishing or recovering membership. Without `--replication-elections on`, managed members serve reads with writes and elections fenced. With `--replication-sync-writes on`, set `--workers` above the number of concurrent writers, since each waiting write occupies a worker. [Bootstrap a group](reference/server/replication-group.md)

## TLS

A `chunks://` listener accepts TLS from `--tls-min-version` up and refuses renegotiation.
TLS 1.2 connections use ECDHE key exchange with AES-GCM or ChaCha20-Poly1305 only; a client offering no such cipher fails the handshake.
TLS 1.3 uses the OpenSSL default cipher suites.
The `--tls-cert` file holds the server certificate followed by any intermediate certificates, which are sent to clients; the `--tls-key` file holds an unencrypted private key.
To renew the certificate, replace both files, then run [RELOAD TLS](reference/server/tls.md) or, on Linux and macOS, send the server SIGHUP.
The server reads both files again and checks that the key matches the certificate.
Connections that start afterwards use the new certificate; open connections keep their session.
If the files are unreadable or do not match, the previous certificate stays in use, RELOAD TLS returns the error, and SIGHUP logs it.
A server with neither a `chunks://` listener nor `--audit-log` keeps the default SIGHUP action and stops.

## PROXY protocol

With `--proxy-protocol v2`, every connection must start with a PROXY protocol version 2 header, as a load balancer such as HAProxy sends it.
The header comes before the TLS handshake on a `chunks://` listener.
Its source address replaces the socket's peer for login bans, the handshake limit, the audit log and connection logs.
A LOCAL header, or one with an unspecified address family, keeps the socket's peer.
A connection without a valid header within `--client-io-timeout-ms` is closed without a reply; headers longer than 1040 bytes are refused.
While the header is read, the connection counts toward `--max-handshakes-per-ip` for the socket's peer.
After a valid header, the source it carries holds the handshake slot until HELLO succeeds or the connection closes.
The first refused header is logged; later ones are counted as rejected connections.
Only TCP over IPv4 and IPv6 is accepted.
With `off`, the server never reads a header, so a client cannot claim another address; listen only where the proxy can reach the server when you use `v2`.

## Logs

The server log goes to standard output at `--log-level`.
The INFO line `ready to accept connections` is written out as soon as the server accepts connections, also to a pipe or file; its `port` field names the port it listens on.

The writer heartbeat logs its first failed refresh. An independent watchdog queues an ERROR when the last published heartbeat reaches five seconds of age, even if a refresh is still in progress.
It repeats the stale-heartbeat error every 30 seconds and queues a recovery message when a fresh heartbeat is published. If the log sink blocks, the bounded diagnostics queue keeps older messages and reports drops when output resumes.

`--slow-statement-ms` logs a WARN line for each statement that took at least that long.
The line names the statement verb, table, user, peer address, duration in milliseconds and, where the server knows it, the number of chunks read or written; it never contains values.
Slow-statement lines are WARN lines, so `--log-level error` leaves them out.

`--audit-log` appends one JSON object per line to the file, creating it readable and writable by its owner only.
Completed events enter a queue of up to 256 lines, and an audit writer appends and flushes them without a disk sync. Replies can arrive before their audit lines.
New events are dropped when the queue is full, and the writer reports the number dropped when output catches up. The server log reports the first file write failure.
The path must name a regular file or nothing yet.
These events are recorded:

| `event` | When |
|---|---|
| `login` | A login succeeds or fails. |
| `create_table`, `alter_table`, `drop_table`, `recover_table` | Schema statements and RECOVER TABLE; ALTER TABLE ... RENAME TO names both tables as `a,b`. |
| `create_index`, `drop_index` | Secondary index definition changes. |
| `promote_table`, `compact_tombstones` | PROMOTE TABLE and COMPACT TOMBSTONES. |
| `create_user`, `alter_user`, `drop_user`, `grant`, `revoke` | User and right statements. |
| `backup` | BACKUP TO or BACKUP STREAM. BACKUP STREAM records `change="stream"`. |
| `restore_table`, `swap_tables` | RESTORE TABLE, with the new table, and SWAP TABLES, with both tables as `a,b`. |
| `reload_tls` | RELOAD TLS. |
| `enable_feature` | ENABLE FEATURE. |
| `replication_hello` | REPLICATION HELLO peer admission. |
| `migrate` | MIGRATE, with each table its steps name, once and in statement order, as `a,b`. |
| `create_slot`, `drop_slot` | Durable feed slot statements. |
| `cancel`, `kill_connection` | CANCEL and KILL CONNECTION, with the connection they name. |

Every line has `time_ms` (UTC milliseconds since the Unix epoch), `connection` (an identifier unique within the server process), `event`, `user`, `peer` and `ok`.
A failure adds `error_code`; a failed login adds `reason`: `wrong_password`, `unknown_user`, `banned`, `no_user`, `invalid_user_name`, `invalid_login`, `channel_binding` (bound to another connection, or not bound on a server that requires it), `channel_binding_required` (not bound, for a user that requires it), `stale_login` (a right proof, but the user's verifier or channel binding requirement changed between HELLO and AUTH in a way that leaves the login otherwise valid, or the user was dropped after the proof was checked and before the connection was admitted) or `max_connections` (the user's connection limit is reached).
A failed login records the valid name from the full HELLO user field or the pending login's name for AUTH. This includes rejected options and terminal framing errors after the login line is read.
A failed login has an empty `user` when the name is unavailable or the user field is invalid. An invalid user field has reason `invalid_user_name`. A ban retains its `banned` reason. See [Users and rights](USERS.md).
Lines add `table`, `target_user`, `slot`, `migration` or `target_connection` when the event names them.
`alter_user` lines add `change`, the form that ran: `verifier`, `add_verifier`, `drop_old_verifier`, `manages_users`, `limit` or `requires_channel_binding`.
Passwords, verifiers, parameter values and block data are never written.

```text
{"time_ms":1760000000000,"connection":4,"event":"login","user":"admin","peer":"198.51.100.23","ok":true}
{"time_ms":1760000000210,"connection":4,"event":"drop_table","user":"admin","peer":"198.51.100.23","ok":false,"error_code":"NO_TABLE","table":"missing"}
```

On Linux and macOS, SIGHUP makes the server reopen the audit log at its path, so you can rotate it by renaming the file and sending SIGHUP.
If the path cannot be opened, the server logs an error and keeps writing to the previous file.
The same SIGHUP also reloads the TLS certificate; see [TLS](#tls).
On Windows, rename the file and restart the server; until then it keeps writing to the renamed file.

## Directory and shared resources

| Flag | Default | Meaning |
|---|---|---|
| `--data-dir` | `data` | Directory containing manifests, users and `tables/`; a fresh directory starts with no tables. |
| `--backup-dir` | unset | Enables BACKUP TO and RESTORE TABLE. Supply a directory path with safe relative destinations and sources below its resolved root. |
| `--read-only` | off | Boolean switch serving a live data directory or a completed backup without accepting changes; see [Read-only](#read-only). |
| `--shared-durability-log` | on | Use shared durability for new single-process `fsync-wal` primary tables when WAL archiving is off. Existing tables retain their recorded durability path. |
| `--no-shared-durability-log` | off | Use native WAL for new `fsync-wal` tables. Tables that already carry the bit keep using the log. ENABLE FEATURE can still mark eligible tables. |
| `--max-loaded-chunks` | `65536` | Shared cache limit counted in chunks across all tables, rather than bytes; chunks in use are not evicted, so it can be exceeded briefly, and `chunkdb_eviction_no_progress_cycles_total` counts eviction passes that freed nothing. |
| `--max-open-wal-streams` | `1024` | Shared append-stream limit; POSIX descriptor reserves may clamp it. |
| `--background-maintenance` | off | Use shared workers for cache eviction, indexed WAL compaction after eviction, and due checkpoints in synced durability modes. |
| `--foreground-relaxed-checkpoints` | off | Run due relaxed write checkpoints on the calling thread. Cache eviction and indexed WAL compaction can still use shared workers with `--background-maintenance`. |
| `--maintenance-workers` | `8` | Positive worker count shared by background maintenance and parallel per-table `FLUSH WAL` barriers. |
| `--background-checkpoint-queue-limit` | `4096` | Per-table queue saturation threshold. With default relaxed scheduling, due writes retain at most one queued checkpoint per resident chunk even after this threshold. Deferred compaction of an evicted chunk uses the bounded queue. |
| `--cache-max-bytes` | `0` | Shared cache limit in bytes across all tables, beside `--max-loaded-chunks`; `0` sets none. |
| `--min-free-disk-bytes` | `0` | Data writes answer `DISK_FULL` while the file system of `--data-dir` has fewer bytes available; `0` turns the check off. |
| `--disk-check-ms` | `1000` | 1–86400000 ms between samples of free space and of the files of tables with `max_disk_bytes`. |
| `--shared-durability-segment-bytes` | `16777216` | Per-segment rotation target in bytes, `1048576`–`67108864`. Tables using shared durability without `max_disk_bytes` reserve this much disk per newly prepared segment. A new table normally reserves 16 MiB, and rotation can hold two reservations at once. Quota-limited tables grow segments from header size. Changing the flag applies the target on the next writer open and affects the size of subsequent reservations. |

To size `--max-loaded-chunks`, divide the server's resident memory growth after a warm-up with your own data and durability mode by `chunkdb_loaded_chunks` from SHOW METRICS.
The resident memory sample includes open WAL streams and memory retained by the allocator. Larger chunks, more or wider columns and variable values can increase the cost per chunk. See [Performance](PERFORMANCE.md#your-workload).
The cache setting also bounds large-chunk containers shared by the tables, including containers being loaded or still held after retirement.
`chunkdb_large_chunk_containers` reports the count, `chunkdb_large_chunk_container_limit` reports its exact limit, and `chunkdb_large_chunk_refusals_total` counts new containers refused at capacity.
A new cache miss that cannot fit returns `BUSY reason=large_chunk_cache_full` before applying a mutation; existing container hits remain usable.
Raise `--max-loaded-chunks` to raise the associated container limit.

`--cache-max-bytes` uses the same per-chunk memory estimate as [SHOW TABLE STATS](reference/chunks/table-stats.md#table-stats), including the chunk object and its retained value, presence, variable value and offset, chunk-column, WAL batch and write scratch storage.
A chunk is measured when it loads and at each of its checkpoints, so writes that grow variable values between checkpoints are counted late.
A cache miss above the byte limit starts eviction of the coldest chunks across all tables, aiming to reduce measured use to roughly fifteen sixteenths of the limit.
Checkpoint growth queues a bounded eviction pass on the maintenance pool even when background checkpoints are off, and overshoot has no fixed byte or time bound if eviction falls behind or a pass cannot free enough eligible chunks.
Chunks in use and chunks with an unrepaired WAL are skipped during eviction.

### WAL streams and resident chunk memory

Budget about 130 B of C++ heap per open WAL stream on Linux x86-64 for the stream object and pool entries. A typical glibc stream on ext4 also uses a 4 KiB stdio buffer and a few hundred bytes of stdio state. The shared `--max-open-wal-streams` cap defaults to 1,024 across all tables and can be lowered by the POSIX descriptor limit. [Stream memory breakdown](design/RESIDENT_CHUNK_MEMORY.md#wal-path-storage-during-a-flush)

With native WAL paths, `fd8331f1` (Release, GCC 15, Linux, AMD Ryzen 5 4600H) measured the following live C++ heap costs with one sparse write per chunk over 16,384 chunks. The figures subtract the empty-store baseline.

| Durability | After load (B/chunk) | After checkpoint (B/chunk) | Open WAL streams after load |
|---|---:|---:|---:|
| `relaxed` | 1,709.9–1,710.1 | 1,715.0–1,715.2 | 0 |
| `fsync-wal` | 1,720.5–1,721.2 | 1,715.6–1,716.3 | 1,024 |

Run this pair three times to repeat the comparison.

```sh
for mode in relaxed fsync-wal; do
  chunkdb_large_world_heap_bench --scenario sparse-writes --heap-accounting \
    --cache 16384 --repeats 1 --durability "$mode"
done
```

In this warm-up, `relaxed` keeps the first write in each chunk's WAL batch and opens zero streams. Each first write flushes in `fsync-wal`, which fills the pool to one stream per 16 chunks at the default cap. This contributes 8.04 B/chunk within the measured C++ heap, plus roughly 270–290 B/chunk in glibc stdio state outside it. Both modes use the same pool when they flush. Long table directory names can add one reusable path buffer per writing thread. Size production memory from your mode's resident memory growth to include stdio and allocator retention. [Benchmark method and attribution](design/RESIDENT_CHUNK_MEMORY.md#tagged-heap-comparison)

## Disk space

`--min-free-disk-bytes` is a sampled write admission threshold for the file system of `--data-dir`. When the latest sample finds fewer bytes available, SET BLOCK, DELETE BLOCK, SET CHUNK, SET CHUNKS, an area write, a COMMIT with writes, CREATE TABLE, CREATE INDEX, PROMOTE TABLE, RESTORE TABLE, MIGRATE and APPLY that advances a follower can answer `DISK_FULL reason=min_free_disk` before mutation.
Reads, DROP TABLE, ALTER TABLE, FLUSH WAL and the statements of an open transaction before its COMMIT still run.
The table option `max_disk_bytes` is a sampled threshold for one table. When its latest sample finds at least that many bytes in the table's files, SET BLOCK, DELETE BLOCK, SET CHUNK, SET CHUNKS, area writes, COMMIT with writes, CREATE INDEX, PROMOTE TABLE and APPLY that advances the table can answer `DISK_FULL reason=max_disk_bytes`. See [Table options](reference/tables/options.md#options).
The server samples at startup and every `--disk-check-ms` on a background thread. Writes between samples can cross either threshold or exhaust the file system's free space.
A sample lists the regular files of each table with `max_disk_bytes`, including any shared durability log files under the table directory. Raise `--disk-check-ms` for tables with many chunks.
At the sampled table limit, maintenance can rotate a nonempty shared log below its normal target and retire it after the native WAL barrier. Maintenance can consume filesystem space for the successor and cut while user writes are refused. The next sample lifts the table's refusal if its files fit again.
Refusals end when a successful sample shows sufficient free space or table use below its limit.
ALTER TABLE ... SET max_disk_bytes requests a sample immediately.
If free space cannot be queried, the last result stands and the server log reports it.
An incomplete table scan keeps that table's last result.
[Expiry sweeps](reference/tables/expiry.md#expiry) can still delete expired blocks while the configured disk limits refuse client writes.
See [Durability](durability/disk-full.md#disk-full) for writes that meet a full disk.

## WAL archive

| Flag | Default | Meaning |
|---|---|---|
| `--archive-dir` | unset | Copies every table's sealed WAL segments, manifests, users file and migrations ledger to this directory, which must not contain or lie in `--data-dir`. |
| `--archive-command` | unset | Instead of `--archive-dir`, runs this command through the system shell for each file: `%p` is its local path, `%f` its name in the archive, `%%` a `%`; exit status 0 means archived. |
| `--archive-interval-ms` | `60000` | 100 to 86400000; how often the server attempts a seal and ships its files. |
| `--archive-retention-ms` | `0` | 0–9223372036854775807 ms. With `--archive-dir`, the newest seal in the current chain older than this age is the pruning boundary. Earlier seals are eligible for pruning, and a segment stays while any retained seal lists it. Zero disables pruning. A positive value is refused with `--archive-command`. |

The two archive flags exclude each other, and `--read-only` refuses them.
A server with either archive flag creates tables without `shared_durability_log` and refuses to open or restore a marked table. WAL archive seals require native WAL ranges and do not carry shared-log redo.
A pass also runs when the server starts and at clean shutdown; see [WAL archive](durability/wal-archive.md#wal-archive) for what a seal record guarantees.
Busy and fenced tables appear in the seal record with their last published positions when available; other tables continue to receive new seal points.
`--archive-command` must leave the source file unchanged and succeed again for a file it already archived with the same bytes.
Substitutions are inserted as shell text, so quote them as your shell and paths require, for example `--archive-command 'aws s3 cp "%p" "s3://bucket/chunkdb/%f"'` in a POSIX shell.
If a pass fails, SHOW STATUS reports `archive` with the error and `staged_bytes`; files waiting to ship stay in the data directory.
A table needs the `feed_slots` feature. It is enabled by default in a fresh directory. If it is disabled, start without the archive flags, run `ENABLE FEATURE 'feed_slots'` and restart.
Starting a writer without the archive flags ends the archive's chain of seal records; the next start with them begins a new chain.
See [WAL archive compatibility](compatibility/wal-archive.md) for the requirements for resuming a chain.
Starting with either archive flag enables the persistent directory feature `wal_archive`. To certify commit times, run `ENABLE FEATURE 'wal_archive_time'` and restart with the same archive configuration. A binary that lacks a recorded feature refuses that directory even after archiving stops.
To change the archive destination or command, first start the writer without archiving to end the existing chain.
An archive command gets up to 30 seconds per invocation, and a clean shutdown gives all commands in the final pass up to 30 seconds in total.

## Read-only

`--read-only` serves a live directory or a completed [backup](BACKUP.md#3-inspect-a-backup). A live reader holds a shared serving lease under `.chunkdb.lock` and creates its lock file if needed. To open an older live directory on a read-only mount, open it first on a writable mount to create the lease. A completed backup opens without a lease and retains its files unchanged.
A live reader can run alongside a standalone writer. Managed replication requires the exclusive serving lease.
For tables with `shared_durability_log`, a live reader uses the writer's stable native WAL snapshots. With the writer stopped, the table requires a certified clean close or a completed directory backup. Start a writer to recover an interrupted session before opening it read-only.
It runs no recovery, checkpoints or maintenance, and reserves no revisions.
It leaves the users file and its permissions as they are, and logs a warning when the file is not owner-only.
GET BLOCK, GET CHUNK, GET AREA, GET BLOCKS, SCAN CHUNKS, AGGREGATE, DESCRIBE, the SHOW statements, PING, RELOAD TLS, CANCEL and KILL CONNECTION work. [GET BLOCKS WHERE](reference/blocks/block-value-lookups.md) can use a secondary index whose persisted coverage matches the readable chunk state. A writer checkpoint can refresh that coverage while the reader stays open. ALLOW SCAN permits a scan from the first page if valid coverage or a usable index is unavailable.
An uncertain ready-index manifest replacement requires writer recovery before the table can offer a stable read-only cut again.
COMMIT, ROLLBACK, UNWATCH and ACK answer as they do when nothing is open, because no transaction or watch can start.
Every other statement answers `INVALID_ARGUMENT reason=invalid_argument <statement> is not available: the server opened its data directory read-only`, including WATCH, BEGIN, FLUSH WAL and BACKUP.

Reads see what the writer has put in its files; a relaxed table can keep the latest changes in the writer's memory until FLUSH WAL.
A chunk read by GET BLOCK or GET CHUNK stays in memory, within `--max-loaded-chunks`, and is read from the files again only after the writer changed its table.
GET AREA and SCAN CHUNKS use chunks in memory and read others from the files without keeping them.
To find a table's chunks after the writer changed it, they read only the chunks the writer changed; after a writer restart or COMPACT TOMBSTONES, or when the writer wrote chunk files more than 4096 times since their last read, they read every chunk of the table once.
Each change the writer makes to a table makes the next read of every chunk of that table load it again.
That load waits for a moment when the writer is not updating the table's files, for at most about 250 ms, and returns an error if there is none; a writer that changes a table without pause can make its reads fail.
The tables, columns and users are the ones that exist at startup.
Restart the read-only server after the writer creates, alters, drops or swaps a table or changes users.
Until then, a table the writer dropped returns an error, and in a table it altered, chunks written after the change return an error while the others are returned with the columns the read-only server started with.

A directory whose last writer stopped without closing it needs recovery, which only a writer runs.
`--read-only` refuses such a directory with a message saying so; start the server once without `--read-only` to recover it.
It also refuses a directory with a pending guarded swap or promotion until a writer finishes it.
The same refusal appears while a writer is recovering a table or finishing a migration; try again once it has.
With `--auth scram` the directory must already have users, because `--read-only` does not create the first administrator.

## Transactions and change feed

| Flag | Default | Meaning |
|---|---|---|
| `--txn-max-duration-ms` | `5000` | 1–31536000000 ms (365 days). Lifetime from BEGIN or BEGIN READ ONLY. Expiry releases private state and retained history. COMMIT after expiry returns `CONFLICT reason=duration` even before the first snapshot. |
| `--max-area-chunks` | `4096` | Requested chunk cells per GET AREA, rectangular GET BLOCKS, AGGREGATE or area write, including empty cells and cells visited by a page. |
| `--max-area-response-bytes` | `67108864` | Byte limit for GET AREA, every GET BLOCKS form, AGGREGATE, area writes, SET CHUNKS and RETURNING rows, including framing. GET BLOCK and SCAN CHUNKS have separate fixed limits. |
| `--txn-max-written-chunks` | `1024` | Distinct chunks written by one transaction or targeted by one [area write or SET CHUNKS](reference/chunks/area-writes.md). |
| `--txn-max-read-chunks` | `8192` | Distinct table and chunk-coordinate pairs read by one transaction. BEGIN READ ONLY keeps no read set and has no such limit. |
| `--txn-max-bytes` | `16777216` | Snapshot bookkeeping, private whole-chunk state (including retained value buffers and offsets), block observations and edits, and block commit staging for one transaction. Also limits private chunk copies for one area write or SET CHUNKS. |
| `--txn-total-bytes` | `268435456` | The same memory across transactions, area writes and SET CHUNKS. Snapshot capture and statements that need private state can reclaim budget from idle transactions past `--txn-max-duration-ms`. |
| `--txn-history-bytes` | `67108864` | Earlier chunk states retained per table for open snapshots, also of BEGIN READ ONLY; overflow cancels oldest transactions. `chunkdb_txn_history_bytes` reports the retained bytes. |
| `--txn-history-total-bytes` | `0` | Earlier chunk states retained across all tables; `0` sets no limit beyond `--txn-history-bytes`. |
| `--request-id-window-ms` | `600000` | 1–86400000 ms. How long the result of a commit with an ID stays known, so that a repeat is answered instead of applied. See [Request IDs](protocol/request-ids.md). |
| `--request-id-max-bytes` | `67108864` | 65536–1073741824 bytes of retained results across users. The oldest leave first, also before the window ends. |
| `--feed-buffer-bytes` | `67108864` | Default live feed budget for tables without an explicit `feed_buffer_bytes` option, shared among watches. |
| `--feed-total-bytes` | `0` | Live feed history and capture buffers across all tables; `0` sets no limit beyond each table's budget. |
| `--tcp-keepalive-ms` | `60000` | Set TCP idle and repeat probe intervals, 1–32767000 ms, for every accepted connection. |
| `--feed-progress-ms` | `1000` | Emit idle or filtered watch progress at most once per interval, 1–2147483647 ms. |
| `--feed-linger-ms` | `30000` | Keep live history after the last watch closes, 0–2147483647 ms; 0 releases it immediately. Writes keep copying into the feed during this interval; slots retain history independently. |
| `--max-watches` | `64` | Concurrent server watches; excess receives BUSY. |
| `--slot-max-bytes` | `1073741824` | Default retained history per slot for tables without an explicit `slot_max_bytes` option; exceeding it marks that slot lost. |
| `--slot-sync-ms` | `5` for native `fsync-wal` writer tables, `100` otherwise | Durable frontier pass interval in ms, 1–2147483647. An explicit value applies to every table. See [Feed statements](reference/feed/watch-and-slot-statements.md#notes). |

Watches release workers and have no idle timeout.
The four area and chunk-count limits must be positive and are reported by HELLO, as are the two request ID limits.
Past `--txn-history-total-bytes`, a write that must keep an earlier state ends the oldest transactions of its own table, whichever tables hold the bytes.
Past `--feed-total-bytes`, a table's capture evicts that table's oldest live history; a change that still does not fit makes that table's watches resync. One table holds at most its own `feed_buffer_bytes` of the total.
See [Transactions](TRANSACTIONS.md) and [Change feed](CHANGE_FEED.md) for outcomes at limits.
A table without an explicit feed/slot limit uses the server defaults each time it opens.
An explicit table limit persists; change it with ALTER TABLE SET.
`DESCRIBE` returns the effective limits.

## Persisted table options

| Flag | Default | CQL option / values |
|---|---|---|
| `--durability` | `relaxed` | `durability_mode`: relaxed, fsync-wal, fsync-checkpoint. |
| `--checkpoint-updates` | `256` | `checkpoint_updates`: update-count checkpoint threshold. |
| `--checkpoint-wal-bytes` | `1048576` | `checkpoint_wal_bytes`: WAL-byte checkpoint threshold. |
| `--wal-group-commit-updates` | `8` | `wal_group_commit_updates`: relaxed-mode batch flush threshold. |
| `--checkpoint-compression` | `none` | `checkpoint_compression`: none or zrle for new images. |

These defaults apply to newly created tables.
An explicitly supplied option flag must match the stored options of each table eligible to open. A flag mismatch refuses startup without changing data. A table whose own stored options conflict with its enabled features is fenced and reported by SHOW STATUS.
Omit flags to use different stored options, or change a table with `ALTER TABLE ... SET`.
The var_max_chunk_bytes option has no flag; its default is 1048576 bytes.
Set it through CQL, from 13 through 67108864 bytes.
See [Operations](OPERATIONS.md) for setup and recovery and the [durability contract](durability/write-acknowledgements.md) for acknowledgement guarantees.

## Table geometry

Create tables with `CREATE TABLE`; see [Tables](reference/tables/table-statements.md).
The default chunk is 16 × 16 blocks and the default large chunk is 8 × 8 chunks.
Geometry belongs to the table definition and remains fixed for the table's lifetime.
Column types are defined with `CREATE TABLE` and can be changed with `ALTER TABLE`.

## File access

Server-created data and backup directories permit owner-only access, mode 0700 on Linux/macOS.
New files use mode 0600 on those platforms; Windows uses protected owner-only access control lists.
Existing users-file permissions are tightened at startup, except with `--read-only`, which logs a warning instead.
`--backup-dir`, existing directories below it and an existing BACKUP TO destination must be owned by the server user or root and not writable by group or others; see [Backup](BACKUP.md).
Bind mounts must grant access to the process owner; see [Docker](DOCKER.md).

TCP keepalive applies before TLS and HELLO.
Linux and macOS round each interval up to whole seconds and send three unanswered probes.
Windows configures millisecond intervals through [Winsock](https://learn.microsoft.com/en-us/windows/win32/winsock/sio-keepalive-vals) and uses its operating system probe count.
A socket configuration failure closes that connection.
Probe timing does not guarantee an exact peer-death detection time.
The shared upper bound matches Linux’s [32767-second limit](https://github.com/torvalds/linux/blob/master/include/net/tcp.h).
