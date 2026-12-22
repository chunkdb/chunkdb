# Conditions

WHERE keeps only present blocks for which the condition is true in GET AREA, GET BLOCKS, AGGREGATE, and SCAN CHUNKS. [GET BLOCKS by value](../reference/blocks/block-value-lookups.md) needs a usable index or explicit ALLOW SCAN. IF in SET BLOCK and DELETE BLOCK also requires true. A table CHECK rejects false and accepts unknown. See [Table checks](../reference/tables/checks.md#checks).

[Area writes](../reference/chunks/area-writes.md) without WHERE affect present blocks. DELETE with WHERE also visits only present blocks. SET with WHERE creates a block at each absent position where the condition is true. Use `WHERE NOT EXISTS` to fill gaps.

For a rectangular GET BLOCKS WHERE covering more than 16 chunks, a session with `block_value_lookup=true` needs a usable index or ALLOW SCAN. Without ALLOW SCAN, the server returns INVALID_ARGUMENT if no index qualifies (`reason=no_index`), the index is unavailable (`reason=index_unavailable`), or the plan exceeds a page bound (`reason=index_candidate_limit`). See [Rectangular block selections](../reference/chunks/chunk-statements.md#arguments).

Use boolean values, EXISTS, comparisons (`=`, `<>`, `<`, `<=`, `>`, `>=`), IS [NOT] NULL, [NOT] BETWEEN, or [NOT] IN with a list of literals or parameters. Combine conditions with NOT, AND, and OR in that precedence order, or use parentheses. Values can use `+`, `-`, `*`, `/`, `%`, and unary minus.

- `column` reads the block and `chunk.column` reads its containing chunk. For an absent block, EXISTS is false and block columns are NULL. Chunk columns keep their values.
- `POS_X`, `POS_Y`, and `POS_Z` are block coordinates. `POS_Z` is zero in 2D. NOW() is Unix milliseconds at the start of a read or the commit time of an ordinary write. Transaction writes cannot use NOW().
- A parameter takes its type from a column operand. An expression such as `$1 < $2` cannot supply that type. A float literal compared with an f32 column is rounded to f32, so f32 0.1 compares equal to the literal `0.1`. Arithmetic with a float literal uses f64, which can represent finite values beyond the f32 range.
- Integer arithmetic is exact within the signed 128-bit range. Overflow gives OUT_OF_RANGE. Integer division or remainder by zero gives INVALID_ARGUMENT. Integer division truncates toward zero and the remainder takes the dividend's sign. Mixed integer and float arithmetic uses f64 and comparisons between them are exact. In floating-point arithmetic, dividing a nonzero finite value by zero yields signed infinity. Dividing zero by zero or taking a remainder with a zero divisor yields NaN. NaN equals nothing and negative zero equals zero.
- Text and bytes compare bytewise. Bits and booleans support equality and inequality. Arithmetic with NULL yields NULL and comparisons with NULL are unknown. AND, OR, and NOT use three-valued logic. LEAST and GREATEST ignore NULL arguments, and COALESCE returns the first non-NULL argument.
- Arithmetic of equal precedence groups from left to right. Write `(a < b) AND (b < c)` for a pair of comparisons. A condition has at most 256 nodes, reported as `max_expression_nodes` by HELLO, and at most 32 levels.
