# Design notes

These notes explain how the server works inside, for people who change its code. Users find commands and guarantees in the [documentation index](../../README.md#documentation).

"In use" means that the server runs the design. "Partly" and "Inactive" notes say at the top what the server does instead.

## Storage

| Note | Topic | Status |
| --- | --- | --- |
| [Chunk model](CHUNK_MODEL.md) | Geometry, chunk columns, coordinate index, tombstones | In use |
| [Columns](COLUMNS_DESIGN.md) | Packed values, block positions, schema history | In use |
| [Extensible storage](EXTENSIBLE_FORMAT_DESIGN.md) | Feature flags and typed extensions | In use |
| [Revisions and frames](FORMAT_V2_DESIGN.md) | Revision tokens and atomic frames | In use |
| [Persistence](PERSISTENCE.md) | Durability modes, checkpoints, barriers, fenced tables, platform syncs | In use |
| [Shared durability log](WAL_FLUSH_SHARING.md) | One sync for the writes of several chunks | In use, default for new `fsync-wal` tables |
| [Maintenance pool](MAINTENANCE_POOL.md) | Background checkpoints, eviction, expiry | In use |
| [Secondary indexes](INDEXES.md) | Runs, builds and lookups by value | In use |
| [Tables](TABLES_DESIGN.md) | Catalog leases, table publication, migrations | In use |
| [Chunk registries](CHUNK_KEY_CACHE.md) | Coordinate hashes and cached chunk lookups | In use |
| [Resident chunk memory](RESIDENT_CHUNK_MEMORY.md) | What a cached chunk costs | In use |

## Transactions and concurrency

| Note | Topic | Status |
| --- | --- | --- |
| [Concurrency](CONCURRENCY.md) | Lock order, ownership, failure rules | In use |
| [Transactions](TRANSACTIONS_DESIGN.md) | Snapshots and commits | In use |
| [Snapshot vectors](TRANSACTION_SNAPSHOT_VECTOR.md) | One cut across tables | In use |
| [Block deltas](TRANSACTION_BLOCK_DELTAS.md) | Observed rows and rebased edits | In use |
| [Block staging](TRANSACTION_BLOCK_STAGING.md) | Reserved memory and undo for a commit | In use |
| [Transaction intents](TXN_INTENT_RECOVERY.md) | Admission of intents in recovery | In use |
| [Expressions](EXPRESSIONS_DESIGN.md) | Conditions, computed values, checks | In use |
| [Area pages](AREA_PAGING.md) | Limits and pages of GET AREA | In use |

## Commit groups

Cross-table commits and request IDs use a synced directory slot. The journal that the other notes describe has code and tests, but no statement activates it.

| Note | Topic | Status |
| --- | --- | --- |
| [Commit groups](COMMIT_GROUPS.md) | The slot, request IDs, tags, and the retained journal | Partly: the journal is inactive |
| [Group records](COMMIT_GROUP_FORMAT.md) | Bytes of decisions, receipts, seals, inventories | Partly: decisions only |
| [Owner bootstrap](COMMIT_OWNER_BOOTSTRAP.md) | Creation of the owner and `ENABLE FEATURE 'commit_groups'` | In use |
| [Owner artifact I/O](COMMIT_OWNER_ARTIFACT_IO.md) | Pinned reads and publication of owner files | Partly: the INACTIVE root only |
| [Owner state and pages](COMMIT_GROUP_OWNER_FORMAT.md) | Bytes of owner roots and trees | Partly: the INACTIVE root only |
| [Owner values](COMMIT_OWNER_VALUES.md) | Bytes of coverage, groups and the counter | Partly: the counter only |
| [Group coordinator](COMMIT_GROUP_COORDINATOR.md) | Checks of a journal owner | Inactive |
| [Group recovery](COMMIT_GROUP_RECOVERY.md) | Evidence that a journal owner needs | Inactive |
| [WAL durability pins](WAL_DURABILITY_PINS.md) | Sync of an exact WAL file | Inactive |

## Feeds, replication and backup

| Note | Topic | Status |
| --- | --- | --- |
| [Change feed](CHANGE_FEED_DESIGN.md) | Order, buffers, archives, slot delivery | In use |
| [Watch delivery](WATCH_DELIVERY_RATE.md) | Delay from a commit to a watch | In use |
| [Slot partitions](SLOT_PARTITIONS.md) | Partitions and consumer groups | In use |
| [Messages](MESSAGES.md) | Application messages in a commit | In use |
| [Catalog revision](CATALOG_REVISION.md) | WATCH CATALOG positions across restarts | In use |
| [Replication feed](REPLICATION_FEED.md) | The stream of a table for followers | In use |
| [Replication apply](REPLICATION_APPLY.md) | Follower tables, APPLY, APPLY GROUP, APPLY CATALOG | In use |
| [Failover](FAILOVER.md) | Promotion, creation of groups, elections, members | In use |
| [Synchronous writes](SYNCHRONOUS_WRITES.md) | Writes with a quorum, log, restart, directory copies | In use |
| [Replicated definitions](REPLICATED_DEFINITIONS.md) | Entries of users, names, indexes, slots and migrations, and their order | In use |
| [Read positions](READ_POSITIONS.md) | Reads on any member that are not older than a position | In use |
| [Backup](BACKUP_DESIGN.md) | Cuts, pins, streams, offline restore | In use |
| [Restore, swap and rename](RESTORE_TABLE.md) | RESTORE TABLE, SWAP TABLES, RENAME TO | In use |
| [Swap guard](SWAP_GUARD.md) | SWAP TABLES by renames | In use on Windows, and in replication groups without a directory exchange |
| [WAL archive](WAL_ARCHIVE.md) | Continuous archive and point-in-time restore | In use |

## Connections and requests

| Note | Topic | Status |
| --- | --- | --- |
| [Reply shapes](PROTOCOL_FOUNDATION.md) | Extension rules, framing, errors, positions | In use |
| [Connections](CONNECTIONS.md) | Socket ownership, credit, cancellation, limits | In use |
| [Users](USERS_DESIGN.md) | SCRAM, rights, recovery | In use |
| [Request I/O](REQUEST_IO.md) | Polling, dispatch, replies | In use |
| [Request latency](REQUEST_LATENCY.md) | Where one request spends its time | In use |
| [Warm read costs](READ_PATH_COSTS.md) | GET BLOCK, GET CHUNK, GET AREA | In use |
| [SET BLOCK write path](SET_BLOCK_WRITE_PATH.md) | Steps of one small write | In use |
