# Try the statement families

Run the examples in order as the first administrator in the [chunk-cli shell](../QUICK_START.md#2-connect-the-shell). Use a fresh data directory to get the outputs shown here. An epoch is shown as `<epoch>`.

| Family | Try it below |
| --- | --- |
| [Blocks](../reference/blocks/block-statements.md) | Write and read a cell with SET BLOCK and GET BLOCK. DELETE BLOCK removes it. GET BLOCKS with a point list reads several specified cells. [GET BLOCKS by value](../reference/blocks/block-value-lookups.md) finds blocks by column value. [EXPLAIN](../reference/blocks/explain.md) shows how such a read will run. |
| [Expressions](../reference/expressions/expressions.md) | Compute a value, guard a write with IF, or filter reads and writes with WHERE. |
| [Chunks and areas](../reference/chunks/chunk-statements.md) | List populated chunks with SCAN CHUNKS. Use GET CHUNK or SET CHUNK for one chunk and GET AREA or GET BLOCKS with TO for a region. SET CHUNK BLOCKS edits a list of blocks in one chunk. See also COMPACT TOMBSTONES and SHOW TABLE STATS. |
| [Area and batch writes](../reference/chunks/area-writes.md) | SET or DELETE across AREA, AREA AROUND or BLOCKS. Replace several chunks together with SET CHUNKS. |
| [Copy and move](../reference/chunks/copy-area.md) | Place blocks of one area at another position or in another table with COPY AREA. MOVE AREA moves them inside one table. |
| [Aggregates](../reference/aggregate/aggregate.md) | Count and sum present blocks with AGGREGATE. |
| [Tables](../reference/TABLES.md#statements) | Define a grid with CREATE TABLE. |
| [Migrations](../reference/migrations/migrate.md) | Record a schema change with MIGRATE. Repeating the same name and statement skips it. SHOW MIGRATIONS lists recorded changes. |
| [Transactions](../reference/transactions/transaction-statements.md) | Read a consistent view with BEGIN READ ONLY and COMMIT. BEGIN also opens a read-write transaction, and ROLLBACK discards pending changes. SHOW COMMIT returns the result of an earlier commit by its [ID](../protocol/request-ids.md). |
| [Change feed](../reference/FEED.md) | Create a durable slot with CREATE SLOT. The family also includes WATCH, WATCH AREA, WATCH CATALOG, `WATCH table REPLICATION`, ACK, UNWATCH, DROP SLOT, SHOW SLOTS, APPLY, APPLY GROUP, APPLY CATALOG, and SHOW APPLIED CATALOG. |
| [Users and rights](../reference/users/user-statements.md) | Check login identities and grants with SHOW USERS. Use CREATE USER, ALTER USER, DROP USER, GRANT, and REVOKE to manage them. |
| [Server](../reference/SERVER.md) | Check connectivity with PING. This family also includes FLUSH WAL, SHOW METRICS, SHOW REPLICATION GROUP, ALTER REPLICATION GROUP, CREATE CLUSTER, CREATE RANGE MAP, SHOW CLUSTER, SHOW RANGE MAP, BACKUP TO, BACKUP STREAM, RESTORE TABLE, RELOAD TLS, SHOW CONNECTIONS, CANCEL, and KILL CONNECTION. Replication peers use the [control statements](../protocol/replication-group.md). |

## Create, write, and read a grid
```cql docs-check
CREATE TABLE cql_grid (kind u8) CHUNK 2 x 2
SET BLOCK 0 0 IN cql_grid kind = 1
GET BLOCK 0 0 FROM cql_grid
SET BLOCK 0 0 IN cql_grid kind = kind + 1 IF kind = 1
SCAN CHUNKS FROM cql_grid
AGGREGATE CHUNK 0 0 FROM cql_grid COUNT(*), SUM(kind)
```
```output
OK
1
kind = 1
2
chunks:
  1) [0, 0, 2]
more = false
epoch = <epoch>
position = 2
retained_deletion_floor = 0
count(*) = 1
sum(kind) = 2
```

## Use a snapshot, update the table, and inspect the server
```cql docs-check
BEGIN READ ONLY
GET BLOCK 0 0 FROM cql_grid
COMMIT
MIGRATE 'cql_grid_label' ALTER TABLE cql_grid ADD COLUMN label text(16) NULL
MIGRATE 'cql_grid_label' ALTER TABLE cql_grid ADD COLUMN label text(16) NULL
CREATE SLOT IF NOT EXISTS 'cql_reader' ON cql_grid
SHOW USERS
PING
```
```output
OK
kind = 2
(nothing written)
applied
skipped
OK
1)
  name = admin
  manages_users = true
  requires_channel_binding = false
  verifiers = 1
  grants:
    * = ADMIN
  server_rights = []
PONG
```
