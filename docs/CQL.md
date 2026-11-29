# CQL

CQL reads and changes chunkdb grids by coordinate. Keywords are case-insensitive. Block, chunk, and area reads, AGGREGATE, SCAN CHUNKS, and DELETE BLOCK use `FROM` before the table name. SET BLOCK and SET CHUNK use `IN`. Enter one statement per line without a trailing semicolon.

## Try the statement families

Run the examples in order as the first administrator in the [chunk-cli shell](QUICK_START.md#2-connect-the-shell). Use a fresh data directory to get the outputs shown here. An epoch is shown as `<epoch>`.

| Family | Try it below |
| --- | --- |
| [Blocks](reference/BLOCKS.md) | Write and read a cell with SET BLOCK and GET BLOCK. DELETE BLOCK removes it. GET BLOCKS reads several specified cells or finds blocks by column value. |
| [Expressions](reference/EXPRESSIONS.md) | Compute a value, guard a write with IF, or filter reads with WHERE. |
| [Chunks and areas](reference/CHUNKS.md) | List populated chunks with SCAN CHUNKS. Use GET CHUNK or SET CHUNK for one chunk and GET AREA or GET BLOCKS with TO for a region. SET CHUNK BLOCKS edits a list of blocks in one chunk. See also COMPACT TOMBSTONES and SHOW TABLE STATS. |
| [Aggregates](reference/AGGREGATE.md) | Count and sum present blocks with AGGREGATE. |
| [Tables](reference/TABLES.md) | Define a grid with CREATE TABLE. Other table statements include ALTER TABLE, DROP TABLE, RECOVER TABLE, CHECK TABLE, SWAP TABLES, SHOW TABLES, DESCRIBE, SHOW STATUS, ENABLE FEATURE, CREATE INDEX, DROP INDEX, and PROMOTE TABLE. |
| [Migrations](reference/MIGRATIONS.md) | Record a schema change with MIGRATE. Repeating the same name and statement skips it. SHOW MIGRATIONS lists recorded changes. |
| [Transactions](reference/TRANSACTION_STATEMENTS.md) | Read a consistent view with BEGIN READ ONLY and COMMIT. BEGIN also opens a read-write transaction, and ROLLBACK discards pending changes. |
| [Change feed](reference/FEED.md) | Create a durable slot with CREATE SLOT. The family also includes WATCH, WATCH AREA, WATCH CATALOG, WATCH REPLICATION, ACK, UNWATCH, DROP SLOT, SHOW SLOTS, and APPLY. |
| [Users and rights](reference/USER_STATEMENTS.md) | Check login identities and grants with SHOW USERS. Use CREATE USER, ALTER USER, DROP USER, GRANT, and REVOKE to manage them. |
| [Server](reference/SERVER.md) | Check connectivity with PING. This family also includes FLUSH WAL, SHOW METRICS, BACKUP TO, BACKUP STREAM, RESTORE TABLE, RELOAD TLS, SHOW CONNECTIONS, CANCEL, and KILL CONNECTION. |

### Create, write, and read a grid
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

### Use a snapshot, update the table, and inspect the server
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

## Names, values, and options

Use lowercase names. In an expression, double-quote a column that reads as a keyword, such as `"exists"`. The object-existence clause starts at `IF NOT EXISTS` or `IF EXISTS`, so `if` itself can be an object name. See [Table and column names](reference/TABLES.md#arguments).

Values include integers such as `-12`, floats such as `1.5`, `2e-3`, `inf`, `-inf`, and `nan`, booleans, and `NULL`. A float literal rounds to the nearest f64, including subnormals such as `1e-310`. An out-of-range literal such as `1e999` gives SYNTAX. Use single quotes for text and double any embedded quote, as in `'it''s'`. Use `x'0a0bff'` for bytes or `b'1010'` for bits, with the first digit representing the lowest bit.

GET BLOCK metadata clauses and the trailing options of GET AREA, GET BLOCKS, AGGREGATE, CREATE SLOT, SHOW SLOTS, and ordinary table watches may appear in any order, once each. A repeat gives SYNTAX. Place `IF NOT EXISTS` immediately after `CREATE SLOT`, before the slot name. Block writes take the clauses in the order IF, RETURNING, PUBLISH, TAG. RETURNING includes block values in the reply. PUBLISH attaches a message to the commit's change. [TAG](PROTOCOL.md#write-tags) on a write or BEGIN labels its commit in the change feed. See [Block replies](reference/BLOCKS.md#returns) and [Publish](reference/BLOCKS.md#publish).

Clients can send binary `$n` parameters for SET BLOCK values and expressions, block-write IF conditions and IF VERSION, WHERE in GET AREA, either WHERE form of GET BLOCKS, AGGREGATE, and SCAN CHUNKS, SET CHUNK forms and META or BLOCKS values, PUBLISH messages, APPLY pushes, CREATE USER and ALTER USER verifiers including ADD VERIFIER, and TAG on writes and BEGIN. HELLO WITH options and the SCRAM exchanges `HELLO 3 USER <name> $1` and `AUTH $1` also accept parameters. See [Protocol](PROTOCOL.md#parameters).

Feed and scan positions are revisions ordered within a table epoch. A reported chunk version can be raised to the table's name floor after a swap, rename, or restore. Use it as an equality token with IF VERSION, which also detects changes to other blocks of the chunk. DESCRIBE reports the schema `version` and the completed commit `revision` as separate fields. A server started with `--read-only` reports a null revision frontier.

`WATCH table SLOT 'name' MEMBER 'worker' ACK TIMEOUT ms` joins a partitioned slot and returns the assigned partitions and the token to quote in `ACK revision GENERATION 'token'`. After a `rebalance` push, issue WATCH again with the same member name and timeout. See [Member groups](reference/FEED.md#member-groups).

## Conditions

WHERE keeps only present blocks for which the condition is true in GET AREA, GET BLOCKS, AGGREGATE, and SCAN CHUNKS. [GET BLOCKS by value](reference/BLOCKS.md#find-blocks-by-value) needs a usable index or explicit ALLOW SCAN. With `HELLO 3 WITH block_value_lookup=true`, larger rectangular GET BLOCKS filters also need a usable index or ALLOW SCAN. Rectangles covering at most 16 chunks scan. Existing sessions keep their rectangular scan behavior. IF in SET BLOCK and DELETE BLOCK also requires true. A table CHECK rejects false and accepts unknown. See [Table checks](reference/TABLES.md#checks).

Use boolean values, EXISTS, comparisons (`=`, `<>`, `<`, `<=`, `>`, `>=`), IS [NOT] NULL, [NOT] BETWEEN, or [NOT] IN with a list of literals or parameters. Combine conditions with NOT, AND, and OR in that precedence order, or use parentheses. Values can use `+`, `-`, `*`, `/`, `%`, and unary minus.

- `column` reads the block and `chunk.column` reads its containing chunk. For an absent block, EXISTS is false and block columns are NULL. Chunk columns keep their values.
- `POS_X`, `POS_Y`, and `POS_Z` are block coordinates. `POS_Z` is zero in 2D. NOW() is Unix milliseconds at the start of a read or the commit time of an ordinary write. Transaction writes cannot use NOW().
- A parameter takes its type from a column operand. An expression such as `$1 < $2` cannot supply that type. A float literal compared with an f32 column is rounded to f32, so f32 0.1 compares equal to the literal `0.1`. Arithmetic with a float literal uses f64, which can represent finite values beyond the f32 range.
- Integer arithmetic is exact within the signed 128-bit range. Overflow gives OUT_OF_RANGE. Integer division or remainder by zero gives INVALID_ARGUMENT. Integer division truncates toward zero and the remainder takes the dividend's sign. Mixed integer and float arithmetic uses f64 and comparisons between them are exact. In floating-point arithmetic, dividing a nonzero finite value by zero yields signed infinity. Dividing zero by zero or taking a remainder with a zero divisor yields NaN. NaN equals nothing and negative zero equals zero.
- Text and bytes compare bytewise. Bits and booleans support equality and inequality. Arithmetic with NULL yields NULL and comparisons with NULL are unknown. AND, OR, and NOT use three-valued logic. LEAST and GREATEST ignore NULL arguments, and COALESCE returns the first non-NULL argument.
- Arithmetic of equal precedence groups from left to right. Write `(a < b) AND (b < c)` for a pair of comparisons. A condition has at most 256 nodes, reported as `max_expression_nodes` by HELLO, and at most 32 levels.
