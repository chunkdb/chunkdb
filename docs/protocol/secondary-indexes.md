# Secondary indexes in the protocol

The `secondary_indexes` feature advertises [CREATE INDEX and DROP INDEX](../reference/tables/secondary-indexes.md#secondary-indexes). CREATE INDEX takes `(column)` for a fixed-width block column or `(column PREFIX n)` for a text or bytes block column, with `n` in 1 through 256 bytes.
The `block_value_lookup` feature advertises [block lookups by value](#block-lookups-by-value), ALLOW SCAN, and the corresponding HELLO option.
An administrator with ADMIN on `*` enables the directory feature before CREATE INDEX. When disabled, the reply is INVALID_ARGUMENT with `reason=feature_disabled` and `feature=secondary_indexes`.
RESTORE TABLE of an indexed table needs the feature in the destination directory and returns the same error without it.
Indexed mutations keep their normal write replies and durability modes. Large mutations can use temporary index files before the write decision.

CREATE INDEX returns OK once the index is ready. The server runs one CREATE INDEX on a dedicated worker and queues one more while other connections can read and write. Further CREATE INDEX requests receive BUSY with `reason=index_build_capacity`.
DESCRIBE returns `indexes`, an array of maps with bulk strings `name` and `column`, `prefix` as an integer for text or bytes and null for fixed-width columns, and bulk string `state` equal to `ready` or `building`. Outside a transaction DESCRIBE includes the building entry with integer `chunks_done` and `chunks_total`. SHOW CONNECTIONS reports the same counts for the CREATE INDEX statement. The total estimates the scan work from the initial populated chunk count and can grow if more chunks are visited.
Only ready definitions participate in index selection. WATCH CATALOG reports committed definitions. CREATE INDEX and DROP INDEX of a ready definition each produce a table event with `action=alter`.
DROP INDEX of an in-progress build waits for cancellation and returns OK. The CREATE INDEX connection receives INVALID_ARGUMENT with `reason=index_build_cancelled`. Reaching the live capture bytes or run limit also cancels the build with that reason. A queued CREATE INDEX evaluates its name and IF NOT EXISTS when the worker starts it.
In a replication group the leader takes both statements and gives [further replies](replication-group.md#synchronous-writes).
When the server cannot confirm the table manifest replacement is durable, index DDL returns `OUTCOME_UNKNOWN stage=index_manifest`. The catalog revision remains unsettled and the table needs recovery.
A durable index definition change followed by a failure to resume service returns INTERNAL with `reason=index_ddl_committed`. Indexed mutations return INTERNAL with `reason=index_recovery_required` after a ready index layer fails closed. In both cases RECOVER TABLE reopens the table.

## Block lookups by value

`GET BLOCKS FROM table WHERE condition` always returns the map `rows`, `more`, `after`, in that order. Each row is `[x, y(, z), values...]`, with signed block coordinates and the same typed values as GET BLOCK. `more` is a Boolean. `after` is a bulk string with the opaque cursor when `more` is true, otherwise null. Send it back as a quoted CQL value following AFTER. A page can contain zero rows and still have a cursor. Current-state indexed pages use key, chunk coordinate and local block order. Transaction pages and scans use chunk coordinate and local block order. LIMIT defaults to 1024 and accepts 1 through 1024 rows.

BEGIN and BEGIN READ ONLY can use an eligible index and read the same snapshot view as a scan. The transaction sees its own staged changes. A read-write transaction records the same whole-chunk dependencies as the scan. A server opened read-only uses manifest-listed runs when their coverage matches the readable disk state. A writer checkpoint can bring those runs up to date while the reader stays open.

Table-wide lookups and opted-in rectangular GET BLOCKS WHERE over more than 16 chunks refuse an unapproved scan with INVALID_ARGUMENT and one of these keys.

- `reason=no_index` means the condition has no usable indexed conjunct or the cursor requires a scan. `columns` carries a comma-separated list of the columns named by WHERE, sorted by name, with chunk columns prefixed by `chunk.`.
- `reason=index_unavailable` means an eligible index is unavailable, for example when a read-only server's runs lag the chunk files or a run is damaged. It also covers a continuation whose index plan is no longer usable.
- `reason=index_candidate_limit` means a rectangular index plan exceeded its seek, candidate or candidate-chunk budget, or a transactional table-wide lookup could not finish its bounded candidate seek. A current-state table-wide lookup returns a continuation at its candidate or chunk-read bound.
- A malformed cursor or a cursor from another table epoch or block schema version returns INVALID_ARGUMENT. A table-wide page whose first row or framing exceeds `max_area_response_bytes` returns OUT_OF_RANGE with `reason=response_limit`.

ALLOW SCAN grants permission to scan when a usable plan is unavailable. An indexed cursor can resume using a replacement index in the same slot on the same column with the same prefix length, within the same table epoch and block schema version. Continue transactional index pages within the same transaction. With ALLOW SCAN, a transaction that reaches its candidate budget can continue from its coordinate position and returns a scan cursor. A scan cursor keeps its scan order and requires ALLOW SCAN on every page.

Without the HELLO opt-in or an explicit ALLOW SCAN, existing connections retain coordinate scans for rectangular GET BLOCKS WHERE. Rectangles covering at most 16 chunks use coordinate reads. The rectangular reply shape is unchanged in all modes.

`BUSY reason=index_changed` means a current-state writer's index changed during candidate recheck, or a read-only lookup could not keep a stable writer generation and validated layers. An uncertain manifest replacement requires writer recovery before a stable read-only cut is available. `BUSY reason=index_resource` means the index could not be admitted because the shared read-only index cache or file resources were exhausted. `BUSY reason=reply_budget` can also occur before any rows are collected when lookup working memory cannot be admitted. Prefix lookups admit their key range storage before constructing the ranges.

## EXPLAIN

The `explain` feature permits EXPLAIN in front of GET AREA, GET BLOCKS with TO or WHERE, SCAN CHUNKS and AGGREGATE. The parameter frames are those of the read. Before any other statement EXPLAIN returns SYNTAX.

The reply is a map with `statement`, `table`, `access`, `index`, `residual`, `reason`, `detail`, `allow_scan` and `refused`, in that order. A later version can add keys at the end. `refused` is a Boolean, `index` is a map or null, and the others are bulk strings or null. `access` is `index` or `scan`. `allow_scan` is `needed`, `not_needed` or `on_index_limit`.

`index` holds bulk strings `name` and `column`, `prefix` as an integer or null, and `ranges`, an array of maps. Each range has `low`, `include_low`, `high` and `include_high`. A bound is a typed value as in GET BLOCK, or null when it is open. The other two are Booleans. A bound of a text prefix index is a bulk string that can end inside a UTF-8 character.

A refusal of the read is part of the report, with `refused` true and the refusal's `reason`. Any other error of the statement is returned as for the read. On a read-only server EXPLAIN opens the index to check its coverage and can return the same `BUSY` errors. See [Explain a read](../reference/blocks/explain.md) for the fields and reasons.
