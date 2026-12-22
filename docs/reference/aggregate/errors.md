# Errors

| Error | When | What to do |
| --- | --- | --- |
| INVALID_ARGUMENT | A column is unknown, or holds no integer or float values. | Check DESCRIBE. |
| INVALID_ARGUMENT | Inside a transaction other than BEGIN READ ONLY, the selector would take the read set past `--txn-max-read-chunks`. | Aggregate a smaller area or commit first. |
| INVALID_ARGUMENT | The coordinates differ from the table's dims, or the selector covers more chunks than the limit. | Aggregate smaller areas and combine their results. |
| INVALID_ARGUMENT | WHERE names an unknown column, mixes types, uses a parameter with no column to infer its type from or a short fixed-width parameter, or divides an integer by zero. | Check DESCRIBE and the condition. |
| NO_TABLE | The table is absent or inaccessible. | Create it or request access. |
| OUT_OF_RANGE | Integer arithmetic in WHERE leaves the 128-bit range. | Change the condition. |
| OUT_OF_RANGE | The reply exceeds the response limit, or an integer SUM or AVG leaves the 128-bit range: `sum(v) is outside the 128-bit integer range`, with `avg(v)` for AVG. | Aggregate a smaller area or fewer functions. |
| PROTOCOL reason=parameter_frame_limit | A WHERE frame exceeds its column's parameter size and the connection closes. | Reconnect and use the [parameter encoding](../../protocol/parameters.md). |
| SYNTAX | The statement repeats a function with the same argument, repeats WHERE or BY CHUNK, has `COUNT(column)`, or its condition does not parse or exceeds its limits. | Check the syntax and the [condition rules](../../cql/conditions.md#conditions). |

[Aggregate reference index](../AGGREGATE.md)
