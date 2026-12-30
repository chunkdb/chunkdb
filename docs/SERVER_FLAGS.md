# Server flags

`chunkdb_server --help` (or `-h`) lists the accepted options. `--background-maintenance`, `--foreground-relaxed-checkpoints`, `--shared-durability-log`, `--no-shared-durability-log`, `--read-only`, `--print-replication-genesis`, `--convert-shared-durability-log`, `--replication-create` and help take no value. Other flags take the next argument as their value.

Numeric flags take decimal digits. Values must be positive unless a row permits zero. `--cache-max-bytes`, `--feed-total-bytes`, `--txn-history-total-bytes` and `--min-free-disk-bytes` accept 0 through 2^60.

## Connection and authentication

| Flag | Default | Meaning and bounds |
|---|---|---|
| `--host` | `127.0.0.1` | Bind address. |
| `--port` | `4242` | TCP port, 0–65535; 0 listens on a free port the system picks, which the `port` field of the INFO line `ready to accept connections` names. A server that waits for its replication group keeps this port when it serves. |
| `--listen-uri` | unset | `chunk://host:port/` or `chunks://host:port/`. Sets address, port and TLS at this point in argument order. The port defaults to 4242 within the URI and 0 picks a free port. Credentials are refused and the path is ignored. Enclose IPv6 literals in brackets, as in `chunk://[::1]:4242/`. |
| `--workers` | CPU thread count, or 4 if unknown | Number of ordinary statement workers. Handshakes, partial requests and stalled replies use I/O pollers. BACKUP STREAM releases its worker after preparing the copy. |
| `--worker-recv-spin-us` | `0` | On POSIX, spend up to 200 µs probing for input before blocking on an active plaintext connection. Two fast follow-up reads qualify it, and queued work takes priority. Spinning uses CPU while waiting. TLS, transactions and watch streams use their ordinary paths. Windows accepts zero. See [Performance measurement method](PERFORMANCE.md#measurement-method). |
| `--client-io-timeout-ms` | `5000` | 1–86400000 ms per [handshake or input phase](protocol/transport-and-greeting.md), input credit wait or period without [reply progress](protocol/deadlines.md). |
| `--idle-connection-timeout-ms` | `60000` | 1–86400000 ms between requests; before HELLO the smaller I/O/idle timeout applies. |
| `--statement-timeout-ms` | `0` | 0–86400000 ms from complete request admission through queue wait and cancellable execution; zero disables it and HELLO may override it. |
| `--max-pending-clients` | `1024` | Complete statements queued for ordinary workers. Statements of replication group peers have their own workers and do not count against it. Additional ready statements wait for queue credit while HELLO and session controls remain available. Open sockets count against the operating system's descriptor limit. |
| `--max-handshakes-per-ip` | `64` | Concurrent connections from an IPv4 address or IPv6 /64 that have yet to authenticate. Excess connections close, with a BUSY reply on a plaintext listener. `0` disables the limit. |
| `--max-line-bytes` | `65536` | Request and frame header line limit including the terminator. Before authentication those lines and the `client_name` payload take at most 8192 bytes, or this limit when smaller. Other parameter payloads have their own bounds. |
| `--max-unparsed-parameter-bytes` | `1048576` | Payload bytes drained after a statement cannot parse or its parameter types cannot resolve; excess closes with PROTOCOL. |
| `--log-level` | `info` | `info`, `warn`, `error`. |
| `--auth` | `scram` | `scram` or `none`; `none` grants all rights and is intended for local development. |
| `--admin-user` | unset | First administrator's name, used only when no users exist. |
| `--admin-password-file` | unset | First administrator's password from the nonempty first line of this file. |
| `--auth-max-failures-per-connection` | `5` | 1–1000 failed login attempts per connection. The last one closes it with `reason=auth_failure_limit`. Invalid HELLO options do not count. |
| `--auth-ban-failures` | `5` | 0–1000000 failed logins from one source address that ban it; `0` disables bans. |
| `--auth-ban-ms` | `1000` | 1–86400000 ms a source address stays banned; when the ban ends, its failures are reset. |
| `--auth-channel-binding` | `allow` | `allow` or `require`; `require` refuses logins not bound to their TLS connection and needs `--auth scram` and a `chunks://` listener; see [Users and rights](USERS.md#channel-binding). |
| `--proxy-protocol` | `off` | `off` or `v2`; with `v2` every connection starts with a PROXY protocol v2 header. |
| `--audit-log` | unset | File receiving the [audit log](server/logs.md#audit-log). |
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

TCP keepalive applies before TLS and HELLO.
Linux and macOS round each interval up to whole seconds and send three unanswered probes.
Windows configures millisecond intervals through [Winsock](https://learn.microsoft.com/en-us/windows/win32/winsock/sio-keepalive-vals) and uses its operating system probe count.
A socket configuration failure closes that connection.

A source address is an IPv4 address or an IPv6 /64.
A successful login from a source address clears the failures of its own user name only.

## Replication group

| Flag | Default | Meaning |
|---|---|---|
| `--replication-member` | unset | This server's member ID in its group, in table-name syntax. With `--replication-bootstrap` one of the IDs in that file. |
| `--replication-endpoint` | unset | The `chunks://host:port/` URI at which the other members and clients reach this server. A member cannot change it. |
| `--replication-create` | off | Make the data directory a new group with this server as its only member. With `--replication-peers` it does so only if every listed server answers, none has a group, and this one is first. Needs the first administrator if the directory has no users. |
| `--replication-peers` | unset | Up to 64 comma-separated endpoints where the server looks for its group. Give every server the same list. It can include the server itself. A server with an empty directory [joins the group](reference/server/replication-group.md#join-a-group) that it finds. |
| `--replication-join-as` | `voter` | `voter` or `learner`. A server that joins as `voter` [gets a vote](reference/server/replication-group.md#how-a-member-gets-its-vote) by itself once it has caught up. A `learner` stays without one until a statement gives it one. The first request to the group counts. |
| `--replication-group` | unset | Group ID of 32 lowercase hexadecimal digits. The server accepts no other group and creates none. |
| `--print-replication-genesis` | off | Take the exclusive writer lock on an initialized, stopped standalone directory, settle its catalog baseline if needed, print its genesis SHA-256, and exit. |
| `--replication-bootstrap` | unset | Path to the common bootstrap file. Supply with `--replication-member` on the first start. |
| `--replication-elections` | `off` | Set to `on` to run elections and replicate membership changes in a bootstrapped group. Requires the peer secret file. A group from `--replication-create` always has elections and synchronous writes. |
| `--replication-sync-writes` | `off` | Set to `on` to take writes on the elected leader and acknowledge them once a majority has them durable. Requires elections. The first start with it changes the directory for good, and later starts need only elections. |
| `--replication-quorum-timeout-ms` | 5000 | The longest wait of a synchronous write for its chunks, and then for the majority, and of a table change for another one, from 100 to 60000 milliseconds. |
| `--replication-handover-ms` | 5000 | How long a leader that gets SIGTERM or SIGINT waits until another member leads, from 0 to 60000 milliseconds. Then it stops in any case. 0 or a second signal stops it at once. [Restart the members](reference/server/replication-group.md#restart-the-members-one-by-one) |
| `--replication-log-retain-bytes` | 268435456 | Payload of applied log entries kept in memory and on disk for members that are away, at least 1048576. A member that missed more takes a copy of the leader's directory. The leader keeps up to twice this while another member reads one. |
| `--replication-peer-secret-file` | unset | The secret that all members of the group share, of at least 16 bytes. The first line is sent and accepted, an optional second line is also accepted, and the rest is ignored. The server reads the file again at each login. Requires elections, or a server that creates, looks for or belongs to a group without a bootstrap file, which cannot start without it. On Linux and macOS only its owner may have access. If root owns the file, its group may also read it, as with mode 0440. [Change the secret](reference/server/replication-group.md#change-the-peer-secret) |
| `--replication-peer-ca-file` | system trust store | CA certificates for TLS verification of peer endpoints. Requires the same as the secret. |
| `--convert-shared-durability-log` | off | With `--print-replication-genesis`, take an exclusive serving lease as well and convert existing shared-log tables to native WAL before printing the digest. Stop the writer and all independent readers first. Rerun with both flags if interrupted. A later WAL archive needs a [new destination](storage-format/shared-durability-log.md#native-wal-conversion). |

Managed startup takes the exclusive writer lock, requires `--auth scram` and a `chunks://` listener with a valid certificate and key, and uses the existing user registry. Start without `--read-only` or WAL archiving. The server validates TLS before publishing or recovering membership. A member ignores `--replication-create`, `--replication-peers` and `--replication-join-as`, and its ID, endpoint and group must agree with the other flags, so the same command serves every start. In a bootstrapped group without `--replication-elections on`, managed members serve reads with writes and elections fenced. With synchronous writes, set `--workers` above the number of concurrent writers, since each waiting write occupies a worker. [Create a group](reference/server/replication-group.md#create-a-group)

## TLS

A `chunks://` listener needs `--tls-cert` and `--tls-key`. See [TLS](server/tls-and-proxy.md#tls) for ciphers and certificate renewal.

## PROXY protocol

Use `--proxy-protocol v2` behind a load balancer that sends PROXY protocol v2 headers. See [PROXY protocol](server/tls-and-proxy.md#proxy-protocol) for what the header changes and which headers are refused.

## Logs

The server log goes to standard output. `--audit-log` records logins and administrative statements in a file, and `--slow-statement-ms` logs slow statements. See [Logs](server/logs.md) for the events, fields and rotation.

## Directory and shared resources

| Flag | Default | Meaning |
|---|---|---|
| `--data-dir` | `data` | Directory containing manifests, users and `tables/`; a fresh directory starts with no tables. |
| `--backup-dir` | unset | Enables BACKUP TO and RESTORE TABLE. Supply a directory path with safe relative destinations and sources below its resolved root. |
| `--read-only` | off | Boolean switch serving a live data directory or a completed backup without accepting changes; see [Read-only server](server/read-only.md). |
| `--shared-durability-log` | on | Use shared durability for new `fsync-wal` primary tables. Existing tables retain their recorded durability path. |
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

See [Cache and memory](server/cache-and-memory.md) for sizing `--max-loaded-chunks` and `--cache-max-bytes`.

### WAL streams and resident chunk memory

`--max-open-wal-streams` is shared by all tables, and the POSIX descriptor limit can lower it. Include stream buffers when you measure [resident memory](server/cache-and-memory.md#wal-streams).

## Disk space

`--min-free-disk-bytes` and the table option `max_disk_bytes` make writes answer `DISK_FULL` before the disk is full. `--disk-check-ms` sets how often both are sampled. See [Disk space limits](server/disk-space.md) for the statements they refuse.

## WAL archive

| Flag | Default | Meaning |
|---|---|---|
| `--archive-dir` | unset | Copies every table's sealed WAL segments, manifests, users file, migrations ledger and request ID results to this directory, which must not contain or lie in `--data-dir`. |
| `--archive-command` | unset | Instead of `--archive-dir`, runs this command through the system shell for each file: `%p` is its local path, `%f` its name in the archive, `%%` a `%`; exit status 0 means archived. The command must contain `%p`; any other `%` sequence is refused. |
| `--archive-interval-ms` | `60000` | 100 to 86400000; how often the server attempts a seal and ships its files. |
| `--archive-retention-ms` | `0` | 0–9223372036854775807 ms. With `--archive-dir`, the newest seal in the current chain older than this age is the pruning boundary. Earlier seals are eligible for pruning, and a segment stays while any retained seal lists it. Zero disables pruning. A positive value is refused with `--archive-command`. |

The two archive flags exclude each other, and `--read-only` refuses them.
A pass also runs when the server starts and at clean shutdown; see [WAL archive](durability/wal-archive.md#wal-archive) for what a seal record guarantees.
Busy and fenced tables appear in the seal record with their last published positions when available; other tables continue to receive new seal points.
`--archive-command` must leave the source file unchanged and succeed again for a file it already archived with the same bytes.
Substitutions are inserted as shell text, so quote them as your shell and paths require, for example `--archive-command 'aws s3 cp "%p" "s3://bucket/chunkdb/%f"'` in a POSIX shell.
If a pass fails, SHOW STATUS reports `archive` with the error and `staged_bytes`; files waiting to ship stay in the data directory. The results of request IDs stay in `chunkdb.requests`, also past their window, until a seal has them.
A table needs the `feed_slots` feature. It is enabled by default in a fresh directory. If it is disabled, start without the archive flags, run `ENABLE FEATURE 'feed_slots'` and restart.
Starting a writer without the archive flags ends the archive's chain of seal records; the next start with them begins a new chain.
See [WAL archive compatibility](compatibility/wal-archive.md) for the requirements for resuming a chain.
Starting with either archive flag enables the persistent directory feature `wal_archive`. To certify commit times, run `ENABLE FEATURE 'wal_archive_time'` and restart with the same archive configuration. A pass can then hold back new statements on a busy table for up to 50 ms, see [WAL archive](durability/wal-archive.md#wal-archive). A binary that lacks a recorded feature refuses that directory even after archiving stops.
To change the archive destination or command, first start the writer without archiving to end the existing chain.
An archive command gets up to 30 seconds per invocation, and a clean shutdown gives all commands in the final pass up to 30 seconds in total.

## Read-only

`--read-only` serves reads from a live data directory or a completed backup. See [Read-only server](server/read-only.md) for the statements it runs, what its reads see and when it refuses to start.

## Transactions and change feed

| Flag | Default | Meaning |
|---|---|---|
| `--txn-max-duration-ms` | `5000` | 1–31536000000 ms (365 days). Lifetime from BEGIN or BEGIN READ ONLY. Expiry releases private state and retained history. COMMIT after expiry returns `CONFLICT reason=duration` even before the first snapshot. |
| `--max-area-chunks` | `4096` | Requested chunk cells per GET AREA, rectangular GET BLOCKS, AGGREGATE, area write, COPY or MOVE, including empty cells and cells visited by a page. |
| `--max-area-response-bytes` | `67108864` | Byte limit for GET AREA, every GET BLOCKS form, AGGREGATE, area writes, SET CHUNKS and RETURNING rows, including framing. GET BLOCK and SCAN CHUNKS have separate fixed limits. |
| `--txn-max-written-chunks` | `1024` | Distinct chunks written by one transaction or targeted by one [area write or SET CHUNKS](reference/chunks/area-writes.md), [COPY or MOVE](reference/chunks/copy-area.md). |
| `--txn-max-read-chunks` | `8192` | Distinct table and chunk-coordinate pairs read by one transaction, COPY or MOVE. BEGIN READ ONLY keeps no read set and has no such limit. |
| `--txn-max-bytes` | `16777216` | Snapshot bookkeeping, private whole-chunk state (including retained value buffers and offsets), block observations and edits, and block commit staging for one transaction. Also limits private chunk copies for one area write, COPY, MOVE or SET CHUNKS. |
| `--txn-total-bytes` | `268435456` | The same memory across transactions, area writes, COPY, MOVE and SET CHUNKS. Snapshot capture and statements that need private state can reclaim budget from idle transactions past `--txn-max-duration-ms`. |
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
| `--slot-sync-ms` | `5` for native `fsync-wal` writer tables, `100` otherwise | Durable frontier pass interval in ms, 1–2147483647. An explicit value applies to every table. See [Slot delivery](reference/feed/slot-delivery.md). |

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
An explicitly supplied option flag must match the stored options of each table eligible to open, except that `--durability relaxed` accepts tables with any mode. A flag mismatch refuses startup without changing data. A table whose own stored options conflict with its enabled features is fenced and reported by SHOW STATUS.
Omit flags to use different stored options, or change a table with `ALTER TABLE ... SET`.
The var_max_chunk_bytes option has no flag; its default is 1048576 bytes.
Set it through CQL, from 13 through 67108864 bytes.
See [Operations](OPERATIONS.md) for setup and recovery and the [durability contract](durability/write-acknowledgements.md) for acknowledgement guarantees.

## Table geometry

Create tables with `CREATE TABLE`; see [Tables](reference/tables/table-statements.md).

The default chunk is 16 × 16 blocks. A third CHUNK side selects 3D. LARGE defaults to 8 × 8 chunks in 2D and 8 × 8 × 1 in 3D.

Geometry belongs to the table definition and remains fixed for the table's lifetime.
Column types are defined with `CREATE TABLE` and can be changed with `ALTER TABLE`.

## File access

Server-created data and backup directories permit owner-only access, mode 0700 on Linux/macOS.
New files use mode 0600 on those platforms; Windows uses protected owner-only access control lists.
Existing users-file permissions are tightened at startup, except with `--read-only`, which logs a warning instead.
`--backup-dir`, existing directories below it and an existing BACKUP TO destination must be owned by the server user or root and not writable by group or others; see [Backup](BACKUP.md).
Bind mounts must grant access to the process owner; see [Docker](DOCKER.md).
