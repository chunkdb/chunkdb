# Find blocks by value

```cql
GET BLOCKS FROM table [RANGE n] WHERE condition [COLUMNS column, ...] [LIMIT n] [AFTER 'cursor'] [ALLOW SCAN]
```

The statement requires READ. Check HELLO for `block_value_lookup` before sending it. It returns a page of rows `[x, y(, z), values...]` for present blocks with coordinates in the signed 64-bit range. Values follow COLUMNS or table schema order. Options may appear in any order, once each.

Without a usable index, include `ALLOW SCAN` on every page, even for `LIMIT 1`. This rule applies to table-wide lookups in every session. The HELLO option `block_value_lookup=true` controls scan permission for [rectangular filters](../chunks/chunk-statements.md#arguments) over more than 16 chunks.

Run this example as an administrator on a writer where `lookup_demo` is unused. The output shows versions from a fresh data directory.

```cql docs-check
ENABLE FEATURE 'secondary_indexes'
CREATE TABLE lookup_demo (height i16, label text(16)) CHUNK 2 x 2
SET BLOCK 0 0 IN lookup_demo height = 12, label = 'apple'
SET BLOCK 2 0 IN lookup_demo height = 8, label = 'apricot'
CREATE INDEX by_label ON lookup_demo (label PREFIX 2)
--json GET BLOCKS FROM lookup_demo WHERE label = 'apple' COLUMNS height LIMIT 100
```

```output
OK
OK
1
2
OK
{"rows":[[0,0,12]],"more":false,"after":null}
```

Put the preferred indexed comparison first in a top-level AND. The first usable conjunct chooses one [secondary index](../tables/secondary-indexes.md#secondary-indexes). A bare block column compared with a literal or binary parameter by `=`, `<`, `<=`, `>` or `>=` qualifies on either side. A bare column also qualifies with BETWEEN, IN, or IS NOT NULL. Bool and bits columns support equality, IN and IS NOT NULL. IS NOT NULL on a float column needs a scan or another usable conjunct because it can match NaN. Null or NaN operands cannot match equality or an ordered comparison. The server checks the complete condition on candidates, including other AND terms and any nested OR.

A text or bytes prefix index can serve `label = 'apple'` or a bytewise range such as `label >= 'app' AND label < 'apq'`. Bounds reaching the declared prefix length can share a key with other values, so the condition compares the full value for each candidate. Rows that share a truncated key use chunk coordinates and local block order within that key.

An OR or NOT around the whole condition, IS NULL, `<>`, and computations on the indexed operand do not select an index. A condition with potentially failing integer arithmetic uses a scan so it reports evaluation errors even on rows an index would skip. ALLOW SCAN permits the fallback wherever a usable index is absent. The server still chooses an eligible index. [EXPLAIN](explain.md) shows which index a read uses, or why it needs a scan.

BEGIN and BEGIN READ ONLY can use an index. A lookup sees the transaction's snapshot and its own staged changes, including deletions. A read-only server serves eligible queries from manifest-listed index runs when they cover the chunk state visible on disk. If they lag, a writer checkpoint can make the index usable while the reader stays open.

The reply has `rows`, `more` and `after`. LIMIT counts rows, defaults to 1024, and accepts 1 through 1024. A current-state indexed page examines up to 4096 candidate positions and performs up to 64 chunk reads. It orders rows by index key, chunk coordinates, then local block index. Scanned and transactional pages walk up to 4096 block slots across up to 64 chunks in chunk coordinate and local block order. Within a chunk, local x varies fastest, then y, then z. Continue with the returned `after` as a quoted string while `more` is true, even if `rows` is empty. Reuse the same filter and parameters. Outside a transaction, each request sees its own current read state.

An indexed continuation requires a usable plan on the same index slot and column with the same prefix length. Use transactional continuations within their transaction. If the plan is unavailable, restart the lookup with ALLOW SCAN to permit a scan. When a transactional page reaches the candidate budget, ALLOW SCAN can continue the same coordinate walk and returns a scan cursor. A scan continuation keeps its scan order and requires ALLOW SCAN. Read-write transactions record the chunks visited by the scan or index plan as whole-chunk reads.

| Error | When |
| --- | --- |
| `INVALID_ARGUMENT reason=no_index` | WHERE cannot use an index and a scan needs ALLOW SCAN. The error names the condition's columns. |
| `INVALID_ARGUMENT reason=index_unavailable` | A matching index cannot serve the query, or an indexed cursor cannot continue on its plan. |
| `INVALID_ARGUMENT reason=index_candidate_limit` | A transactional page exceeds its candidate seek bound. ALLOW SCAN permits the bounded scan. |
| `BUSY reason=index_changed` or `reason=index_resource` | The lookup cannot use a stable index or its cache or file resources are exhausted. An uncertain index publication requires writer recovery. |
| `OUT_OF_RANGE reason=response_limit` | A row or the framing it needs exceeds the response byte limit. A lone row can use a terminal page if bounded lookahead finds no next match. Request fewer columns. |

[Block reference index](../BLOCKS.md)
