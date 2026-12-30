# Area writes and SET CHUNKS

The HELLO feature `area_writes` permits [SET and DELETE over selections and SET CHUNKS](../reference/chunks/area-writes.md). Outside a transaction each statement commits a single table's changes together. GET and SCAN replies retain their [read formats](read-metadata.md).

The feature `area_copy` permits [COPY and MOVE over selections](../reference/chunks/copy-area.md). They have the same reply, which describes the target table, and the same limits and errors. A source and a target table whose columns do not pair give `INVALID_ARGUMENT reason=incompatible_columns`. An unavailable or replaced table can give [CONFLICT](transactions.md#conflicts-and-unknown-outcomes) also outside a transaction. TAG is a parameter, and so are values of WHERE, which take the types of the source columns.

The success reply is a map with these keys in order.

| Key | Wire value |
| --- | --- |
| `chunks` | Unsigned count of chunks that took a new version. |
| `blocks` | Unsigned count of block positions created, changed or deleted. Each position counts once. |
| `versions` | Array of `[cx, cy, version]` or `[cx, cy, cz, version]`, in ascending signed chunk coordinate order. Every version is the same unsigned revision. |
| `rows` | Only with RETURNING. Array of `[x, y, values...]` or `[x, y, z, values...]` in chunk order, then local block index order with x varying fastest. |

An unchanged block contributes no row. OLD omits a block that was absent before the write, and NEW one that is absent after it. Values use [GET BLOCK encoding](returning.md). An empty result has zero counts, an empty `versions` array and, if requested, an empty `rows` array. It emits no change. A nonempty commit produces one [change push](watch-and-durable-slots.md) with all matching members and one optional [tag](write-tags.md).

Inside a transaction `versions` is null and the counts and rows describe what the statement changed in the private view. COMMIT publishes the change. A change push of an area write or SET CHUNKS has a null `txn` unless its transaction wrote several tables. `ID $n` on these statements gives SYNTAX. Give the [ID](request-ids.md) to BEGIN.

For example, changing one block in each of two chunks can give the following decoded reply.

```json
{"chunks":2,"blocks":2,"versions":[[-1,0,42],[0,0,42]],"rows":[[-1,0,12],[0,0,12]]}
```

Send one [parameter frame](parameters.md) per full form in SET CHUNKS. Parameter indices determine frame order. IF VERSION and IF ABSENT check the destination under the group locks. If several conditions fail, the first in chunk coordinate order determines the error. A failure returns only the error and publishes no change.

```text
-ERR VERSION_MISMATCH reason=if_version chunk=-1,0 current=42
-ERR VERSION_MISMATCH reason=if_absent chunk=0,1,2 current=43
```

`current` is the reported destination version, or zero without a retained identity. The `chunk` field has the table's two or three signed coordinates separated by commas. A condition failure rejects the entire batch. A malformed form, duplicate destination or different schema also rejects the batch.

The server checks the whole reply against `limits.max_area_response_bytes` before committing. Overflow returns OUT_OF_RANGE. With RETURNING, either the row or byte limit gives [`reason=returning_limit`](returning.md). If the connection closes before the complete reply arrives, the commit outcome can be unknown.
