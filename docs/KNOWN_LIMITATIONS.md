# Known limitations

These limits apply to chunkdb 2.0.

## Queries and transactions

- CQL has no joins. [Lookups by value](RELATED_DATA.md#look-up-blocks-by-value) can use fixed-width or text and bytes prefix indexes. CREATE INDEX pauses table admission when it starts capturing writes and when it publishes the index. Reads and writes can run during the scan.
- AGGREGATE can summarize a selection as a whole or group it by chunk. Area size and reply size are bounded by `--max-area-chunks` and `--max-area-response-bytes`. See [Aggregates](reference/aggregate/aggregate.md).
- A transaction can read and write several tables at one snapshot. Cross-table writes and writes with a [request ID](protocol/request-ids.md) require `commit_groups`. On a standalone server both run one at a time in a data directory and cost several file syncs each in every durability mode. In a replication group they go through the log like every other write. By default a transaction can write 1,024 chunks and read 8,192 distinct table and chunk-coordinate pairs. A read-only transaction has no chunk read-set limit. Duration, snapshot bookkeeping, private state, and retained history are bounded. Plain area reads and scan pages can observe concurrent changes. See [Transactions](TRANSACTIONS.md).
- The table's dimensionality and its chunk and large-chunk shapes are fixed at creation. Permissions apply to tables, with no coordinate-level grants. See [Table definitions](reference/tables/table-statements.md) and [Users and rights](USERS.md).

## Filesystem and durability

- One writer process owns a data directory. Chunkdb does not shard data across servers. Keep the directory on a local filesystem. A shared filesystem must enforce writer locks across hosts. See [Writer ownership](durability/writer-ownership.md#writer-ownership).
- On a standalone server in relaxed mode, a crash or power loss can lose acknowledged ordinary writes. A successful FLUSH WAL makes earlier acknowledged writes durable, and a successful transaction COMMIT is durable in every mode. A replication group confirms a write after a majority has synced it, whatever the durability mode. The filesystem and device must honor the required sync and atomic publication operations. See [Durability](DURABILITY_CONTRACT.md).
- A `--read-only` server loads the tables, schemas, and users at startup. Its reads can fail while a writer is changing a table. Restart it to pick up metadata changes. It cannot open the directory of a member of a replication group, whose followers serve reads instead. See [Read-only mode](SERVER_FLAGS.md#read-only).
- SWAP TABLES requires atomic directory exchange on Linux and macOS, except in a replication group. On Windows a writer restart finishes an interrupted swap before serving either name. See [Tables](reference/tables/table-names.md).
- A multi-table backup captures one cut across its tables. Full restore runs offline into a new directory. RESTORE TABLE restores one table online. See [Backup and restore](BACKUP.md).
- A member of a replication group cannot archive its WAL, so a group has no restore to a point in time between two backups. See [WAL archive](durability/wal-archive.md).
- A restore to a time needs a later time bound of each table in the WAL archive. Many sessions that constantly commit over several tables or write with request IDs can keep a table without one until the load drops. A restore to a seal still works. See [WAL archive](durability/wal-archive.md).
- Recovery can repair an incomplete WAL tail left by a crash. It rejects malformed headers and corrupt interior records. A table that lost its revision clock does not open for writing. See [Storage format](storage-format/wal-recovery.md) and [Rebuild a lost version clock](REBUILD_VERSION_CLOCK.md).
- The server refuses unsupported storage layouts. See [Compatibility](COMPATIBILITY.md).
- The chunk cache's count limit is soft. Chunks in use can temporarily keep the count above it, and memory per chunk depends on geometry and values. As a table grows, so do its filesystem entries and in-memory coordinate index. See [Directory and shared resources](SERVER_FLAGS.md#directory-and-shared-resources).
- ALTER waits for active statements on its table. On a standalone server RECOVER TABLE can reopen a fenced table, and a migration with an unknown outcome requires restarting the writer. In a replication group a member that fails needs a restart, and a migration with an unknown outcome is repeated on the current leader. See [Tables](reference/TABLES.md) and [Durability](DURABILITY_CONTRACT.md).

## Change feed and replication

- Live watches retain bounded history and can require a resync. Durable slots also have a retention limit, 1 GiB per slot by default. A lost slot requires rebuilding consumer state and recreating the slot. See [Change feed](CHANGE_FEED.md).
- Compacting tombstones forgets retained empty chunk identities and raises the deletion floor. `SCAN CHUNKS SINCE` below that floor returns `RESYNC_REQUIRED`, and the scan consumer must rebuild its view. Resume from a durable slot depends on the slot's retained history, which compaction leaves intact. See [Tombstones](reference/chunks/tombstones.md#tombstones).
- Replication of a follower table is asynchronous. A relay forwards the pushes from `WATCH table REPLICATION` to APPLY in order. Stop on a gap in the stream, a `resync` or any APPLY error. Forwarding a later commit or progress push can advance the follower past missing changes. APPLY CATALOG reconciles follower names and epochs. [APPLY GROUP](reference/feed/apply.md#apply-group) applies the parts of a cross-table transaction together. See [Operate a follower table](REPLICATION.md) and [APPLY](reference/feed/apply.md#apply).
- On standalone servers, stop and fence the former primary before you promote a follower with PROMOTE TABLE. A promoted follower can be missing writes acknowledged by the former primary. See [Replication and loss of a primary](durability/primary-loss.md#replication-and-loss-of-a-primary).
- A [replication group](REPLICATION_GROUP.md) replicates a whole data directory and takes writes only with a majority of its voters. It has at most 64 members. Only an empty directory can join, the endpoint of a member cannot change, and a removed member cannot return with its directory. A lost voter is replaced only by a statement.
- Every member of a group needs room for all tables and for the history of all slots. A member that missed more than the log keeps takes a full copy of the leader's directory, which needs room for a second copy of the tables on both servers. The retained log is held in memory.
- Only the leader of a group takes writes and changes of definitions and delivers slots. When the leadership moves, a slot sends the changes after its last committed position again. Another member can serve older data, unless a read requires a [position](protocol/read-positions.md). Such a read waits while the member changes a whole table or scans one for an index. A revoked right works on another member until it applies the change.
- One commit in a group has at most 20 MiB, and so have the definitions of one migration. One chunk takes one commit per round trip to the majority, and expiry deletes one chunk per round trip.
- `COMPACT TOMBSTONES` and changes of a table close the table on every member for as long as they take. A migration closes all tables that it changes together, and a feature that tables have too closes all of them. `CREATE INDEX` waits for the build of every member that follows the leader, and a member that was away applies no write while it scans the table.
- A group refuses `APPLY`, `PROMOTE TABLE`, `RECOVER TABLE`, `RESTORE TABLE` and `CREATE TABLE ... WITH follower`, and it cannot use the features `shared_durability_log`, `wal_archive` and `wal_archive_time`. See [Take writes with a quorum](reference/server/replication-group.md#take-writes-with-a-quorum).

## Connections and logging

- The server has no HTTP endpoint. SHOW METRICS returns Prometheus text over a chunkdb connection, and the exporter serves it over HTTP. See [Export metrics](EXPORTER.md).
- Server audit records are queued and flushed without a disk sync. A full queue can drop new events, and power loss can lose recent entries. An audit write failure does not fail the statement. On Windows, restart to reopen a rotated audit log. See [Logs](SERVER_FLAGS.md#logs).
- Channel binding needs TLS to reach the chunkdb server. If a load balancer terminates TLS, the server cannot require channel binding for those clients. A certificate whose signature has no single hash, such as Ed25519, needs TLS 1.3 and `tls-exporter` for channel binding. See [TLS](SERVER_FLAGS.md#tls).
- The server accepts the binary PROXY protocol v2 header. See [PROXY protocol](SERVER_FLAGS.md#proxy-protocol).
- Native Windows builds use MSYS2 UCRT64 on Windows 10 or later. See [Windows native](WINDOWS_NATIVE.md).
