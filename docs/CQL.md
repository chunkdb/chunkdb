# CQL reference

CQL is the statement language you use to read and change chunkdb tables.
Keywords are case-insensitive.
Block, chunk and area reads, AGGREGATE, SCAN CHUNKS and DELETE BLOCK name a table after `FROM`. SET BLOCK and SET CHUNK use `IN`.

The examples use the [chunk-cli shell](QUICK_START.md#2-connect-the-shell).
Input and output appear in separate blocks; shell prompts are omitted.
The examples show the output of this version of the server.
Generated passwords, epochs, and timestamps appear as named placeholders.

## Statements

| Reference | Statements |
| --- | --- |
| [Blocks](reference/BLOCKS.md) | GET BLOCK, SET BLOCK, DELETE BLOCK |
| [Expressions](reference/EXPRESSIONS.md) | Computed values in SET BLOCK, IF conditions in block writes, and WHERE in reads |
| [Chunks and areas](reference/CHUNKS.md) | GET CHUNK, SET CHUNK, GET AREA, GET BLOCKS, SCAN CHUNKS, COMPACT TOMBSTONES, SHOW TABLE STATS |
| [Aggregates](reference/AGGREGATE.md) | AGGREGATE |
| [Tables](reference/TABLES.md) | CREATE TABLE, ALTER TABLE, DROP TABLE, RECOVER TABLE, CHECK TABLE, SWAP TABLES, SHOW TABLES, DESCRIBE, SHOW STATUS, ENABLE FEATURE, CREATE INDEX, DROP INDEX |
| [Migrations](reference/MIGRATIONS.md) | MIGRATE, SHOW MIGRATIONS |
| [Transaction statements](reference/TRANSACTION_STATEMENTS.md) | BEGIN, COMMIT, ROLLBACK |
| [Feed statements](reference/FEED.md) | WATCH, WATCH AREA, WATCH CATALOG, ACK, UNWATCH, CREATE SLOT, DROP SLOT, SHOW SLOTS, APPLY |
| [User statements](reference/USER_STATEMENTS.md) | CREATE USER, ALTER USER, DROP USER, GRANT, REVOKE, SHOW USERS |
| [Server statements](reference/SERVER.md) | PING, FLUSH WAL, SHOW METRICS, BACKUP TO, BACKUP STREAM, RESTORE TABLE, RELOAD TLS, SHOW CONNECTIONS, CANCEL, KILL CONNECTION |

## Names and values

See [Tables](reference/TABLES.md#arguments) for column types, identifiers, defaults, and limits.
Use integers such as `-12`, floats such as `1.5` or `2e-3`, booleans, or `NULL`.
Float values also accept `inf`, `-inf` and `nan`.
A float literal reads as the nearest f64, subnormal values such as `1e-310` included; one beyond the f64 range, such as `1e999`, is refused with SYNTAX.

Quote text with single quotes and double an embedded quote: `'it''s'`.
Bytes use hexadecimal literals such as `x'0a0bff'`.
Bits use literals such as `b'1010'`, with the first digit representing the lowest bit.

GET BLOCK metadata clauses and the options of GET AREA, GET BLOCKS, AGGREGATE, CREATE SLOT, SHOW SLOTS and WATCH table can appear in any order, once each. A repeated option in those groups is refused with SYNTAX. Block writes use the order IF, RETURNING, PUBLISH.
`IF` starts `IF [NOT] EXISTS` only when NOT or EXISTS follows it, so a table, column, user or check named `if` can be named where that clause may appear, as in `DROP TABLE if`.
Client APIs supply binary `$n` parameters for SET BLOCK values and expressions, block-write IF conditions and IF VERSION, WHERE in GET AREA, GET BLOCKS, AGGREGATE and SCAN CHUNKS, SET CHUNK forms and META values, PUBLISH messages, APPLY pushes, and CREATE USER and ALTER USER verifiers (including ADD VERIFIER). HELLO WITH options and the SCRAM exchanges `HELLO 3 USER <name> $1` and `AUTH $1` also accept parameters.
See [Protocol](PROTOCOL.md#parameters) for encoding.

Feed and scan positions use producing commit revisions ordered within a table epoch. A reported chunk version can instead be its table's name floor after a swap, rename or restore. Use it as an equality token with IF VERSION.
DESCRIBE's schema `version` differs from its completed commit `revision`; read-only mode returns null for that frontier.
Use IF VERSION for equality checks against the containing chunk, including changes to other blocks in that chunk.
Use IF with a [condition](#conditions) to test the block's own values in the same step as the write.
Add RETURNING to SET BLOCK or DELETE BLOCK to receive the block before or after the write in the same reply; see [Blocks](reference/BLOCKS.md#returns).
Add PUBLISH to a write to deliver an application message in its commit's change; see [Blocks](reference/BLOCKS.md#publish).

## Conditions

GET AREA, GET BLOCKS, AGGREGATE and SCAN CHUNKS take `WHERE condition` and keep only the present blocks for which the condition is true.
SET BLOCK and DELETE BLOCK take `IF condition`, and SET BLOCK values may be computed from the block; see [Expressions](reference/EXPRESSIONS.md).
A table's `CHECK (condition)` rejects a resulting block when the condition is false. An unknown condition passes a CHECK. See [Tables](reference/TABLES.md#checks).

```text
condition := condition OR condition | condition AND condition | NOT condition | ( condition )
           | EXISTS | value op value | value IS [NOT] NULL
           | value [NOT] IN ( literal or $n, ... ) | value [NOT] BETWEEN value AND value | bool_column
value     := literal | $n | column | chunk.column | POS_X | POS_Y | POS_Z | NOW()
           | value + value | value - value | value * value | value / value | value % value | - value
           | LEAST(value, ...) | GREATEST(value, ...) | COALESCE(value, ...) | ( value )
op        := = | <> | < | <= | > | >=
```

- `column` is a block column and `chunk.column` a chunk column of the same chunk; quote a column named like a keyword: `"exists"`.
- `POS_X`, `POS_Y` and `POS_Z` are the block's coordinates, with `POS_Z` zero in 2D. `NOW()` is Unix milliseconds at the start of a read or the commit time of an ordinary write. Transaction writes cannot use NOW().
- A literal or `$n` takes the type of the column it is compared or combined with; a parameter with no column beside it, as in `$1 < $2`, is refused.
- A float literal compared with an f32 value is rounded to the nearest f32, as an f32 `$n` would be: with an f32 column `f` holding 0.1, `f = 0.1` is true; arithmetic with a float literal computes in f64, and a finite literal beyond f32, such as `1e39`, keeps its value.
- Integers compute exactly in the signed 128-bit range. Results outside it give `OUT_OF_RANGE`. Integer division or remainder by zero gives `INVALID_ARGUMENT`. `/` truncates toward zero and `%` takes the sign of the dividend.
- An integer with a float computes in f64, but comparisons between them are exact; NaN equals nothing, and -0 equals 0.
- Text and bytes compare bytewise; bits and bool support `=` and `<>`.
- Arithmetic with NULL is NULL; a comparison with NULL is unknown, AND, OR and NOT follow three-valued logic, and an unknown condition is false.
- LEAST and GREATEST ignore NULL arguments; COALESCE returns its first argument that is not NULL.
- For an absent block, EXISTS is false and every block column is NULL; chunk columns keep their values.
- Arithmetic chains from left to right, so `a - b - c` is `(a - b) - c`; comparisons do not chain: write `(a < b) AND (b < c)`, not `a < b < c`.
- A condition has at most 256 values, columns, operators and list items, reported as `max_expression_nodes` by HELLO, and at most 32 levels.

## Related data

chunkdb has no query planner and does not join tables.
See [Related data](RELATED_DATA.md) for keeping data together, reading related chunks of two tables, and derived tables.
