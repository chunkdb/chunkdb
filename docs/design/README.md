# Design notes

- [Backup](BACKUP_DESIGN.md): pinned cuts, metadata capture and guarded publication.
- [Change feed](CHANGE_FEED_DESIGN.md): producer ordering, buffers and durable archives.
- [Columns](COLUMNS_DESIGN.md): packed state, positional block addressing and schema translation.
- [Concurrency](CONCURRENCY.md): lock admission, ownership and fail-closed paths.
- [Connections](CONNECTIONS.md): socket ownership, sessions, cancellation and admission limits.
- [Expressions](EXPRESSIONS_DESIGN.md): conditions and computed assignments, typing and evaluation.
- [Extensible format](EXTENSIBLE_FORMAT_DESIGN.md): feature flags and typed extensions.
- [Secondary indexes](INDEXES.md) covers index builds, maintenance and block lookups.
- [Messages](MESSAGES.md): application messages in a commit, their WAL TLV and change feed representation.
- [Replication apply](REPLICATION_APPLY.md) covers follower tables, APPLY of commits, schema changes and maintenance, cross-table groups and catalog apply.
- [Failover](FAILOVER.md) covers promotion, discovery, lineage and replication durability.
- [Revisions and frames](FORMAT_V2_DESIGN.md): persistent equality tokens and atomic mutations.
- [Request I/O](REQUEST_IO.md): polling, reads, dispatch and replies on the request path, and how changes to them are measured.
- [Table restore](RESTORE_TABLE.md): online RESTORE TABLE, SWAP TABLES, RENAME TO and feed resync.
- [Swap guard](SWAP_GUARD.md): SWAP TABLES by guarded renames where no atomic exchange exists.
- [Tables](TABLES_DESIGN.md): catalog leases and directory publication.
- [Transactions](TRANSACTIONS_DESIGN.md): snapshot history and durable decisions.
- [Users](USERS_DESIGN.md): SCRAM, rights and metadata recovery.
- [WAL archive](WAL_ARCHIVE.md) covers continuous archiving, retention, backup scope and restore by seal, revision or commit time.
- [Slot partitions](SLOT_PARTITIONS.md): partitioned slots, per-partition positions and consumer groups.
- [Replication feed](REPLICATION_FEED.md) describes the single-table stream for follower updates.

- [Persistence design](PERSISTENCE.md) records checkpoint, rollback, publication, and platform sync details.
- [Warm read costs](READ_PATH_COSTS.md) traces GET BLOCK, GET CHUNK and GET AREA from request bytes to reply bytes.
