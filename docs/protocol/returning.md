# RETURNING

[Area writes](area-writes.md) with RETURNING append `rows` to the `chunks`, `blocks` and `versions` map. Each row describes a changed block. The row and byte limits apply to the whole statement.

SET BLOCK and DELETE BLOCK with RETURNING answer the map `{applied, version, rows}` instead of a version.
`applied` is false when IF VERSION or the IF condition refused the write; nothing changed and `rows` is empty.

`version` is the chunk's version after the write, or its current version when refused. A refusal on a never-written chunk returns null. Outside a transaction, deleting from a never-written chunk returns zero unless PUBLISH creates a commit. Inside a transaction it is the version in the transaction's view, null for a chunk the transaction wrote.

`rows` is an array of rows `[x, y, values...]`, with z after y in a three-dimensional table, and values in the order RETURNING names them, encoded as GET BLOCK encodes them.
An OLD row comes only from a block present before the write; a NEW row holds the block as GET BLOCK reads it after the write.
SET BLOCK and DELETE BLOCK each return at most one row. The server reports the RETURNING row ceiling as `limits.max_returning_rows` and bounds a reply with a row by `max_response_bytes`. The byte count includes framing and every occurrence of a repeated column, for both OLD and NEW. A row that takes the reply over either bound gives `OUT_OF_RANGE reason=returning_limit bound=<max_returning_rows | max_response_bytes> limit=<n>` and the write changes nothing.
The rows are read under the write's lock and the reply is written after that lock is released, row by row under the reply progress deadline.
A connection that closes after the commit point and before the whole reply arrives leaves the outcome unknown to the client: the write may be applied.
Read the block to inspect its state before deciding whether to resend the write after a lost reply, or give the write a [request ID](request-ids.md): its repeat returns the revision with null `rows`.

The `returning` feature permits [RETURNING](#returning) on SET BLOCK and DELETE BLOCK; `limits.max_returning_rows` bounds its rows and `limits.max_expression_nodes` each expression.
