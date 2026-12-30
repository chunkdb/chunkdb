# Parameters

A lexical scan counts `$n` tokens outside quoted literals and identifiers, independently of whether the statement parses.
That count determines the number of following frames.
Valid statements use unique indices from `$1` through `$n`; frames bind by numeric index even when references appear out of order.
Each frame is `$<byte length>\r\n<bytes>\r\n`; `$-1\r\n` means NULL.
The server also accepts LF for either request frame line ending.
These are data bytes and are never parsed as CQL text.
A parameter in a WHERE condition is encoded as the type of the column it is compared or combined with.

| Column / value | Parameter bytes |
|---|---|
| uN, iN | 8-byte little-endian integer, range checked against the column. |
| bool | One byte, 0 or 1. |
| f32, f64 | IEEE 754 little-endian, 4 or 8 bytes. |
| bits(N) | ceil(N/8) bytes, lowest bit first. |
| text, bytes | UTF-8 text or uninterpreted bytes, within the column bound. |
| SET CHUNK or SET CHUNKS form | [Chunk form](chunk-form.md#chunk-form). SET CHUNKS requires a full form for each destination. |
| Expression | The type of the column operand it meets ([Conditions](../cql/conditions.md#conditions)). |
| SET BLOCK or DELETE BLOCK IF VERSION $n | 8-byte little-endian u64. SET CHUNK and SET CHUNKS require a literal version. |
| CREATE USER or ALTER USER VERIFIER, including ADD VERIFIER | [SCRAM verifier](../reference/users/user-statements.md#arguments), at most 512 bytes. |
| PUBLISH $n | The message bytes, at most `limits.max_message_bytes`. |
| TAG $n | The write tag as 0–256 binary bytes. |
| ID $n | The request ID as 1–64 binary bytes. |
| APPLY, APPLY GROUP, APPLY CATALOG | One RESP3 push per parameter, up to `--feed-buffer-bytes` for all parameters together. See [APPLY](../reference/feed/apply.md). |

The combined payload limit is 67,117,056 bytes for WHERE parameters on reads, SET BLOCK, DELETE BLOCK, [area writes, COPY, MOVE and SET CHUNKS](area-writes.md), and SET CHUNK with META or BLOCKS. Add 256 bytes for an explicit TAG, even when empty, 64 bytes for an ID, and `limits.max_message_bytes` for a PUBLISH parameter. SET CHUNK with a form has a separate form bound.

The server checks each declared length before reading the body. NULL contributes zero bytes. The total uses actual lengths, so several small values can fit even if their column maxima add up to more.

An oversized typed frame ordinarily closes the connection with `PROTOCOL reason=parameter_frame_limit`. Exceeding the combined parameter payload limit closes it with `INVALID_ARGUMENT reason=statement_parameter_limit`.
Invalid statements, missing tables and unknown parameter columns drain their frames under `--max-unparsed-parameter-bytes`, default 1048576 payload bytes. A write with an ID outside a transaction reads them under the statement bound instead, so that a [repeat](request-ids.md#repeat-a-write) can be answered.
Before HELLO, a non-handshake statement or wrong protocol version receives PROTOCOL and closes without waiting for advertised frames.
Recoverable HELLO syntax and option errors drain their frames before replying, so a later handshake remains correctly framed.
Repeated or gapped indices still determine the drain count by token occurrence; quoted `$n` text does not count.
After draining, SYNTAX, UNKNOWN_COMMAND or the semantic error leaves the connection usable.
Malformed framing or an excessive discard size receives PROTOCOL and closes; unread payload bytes never become statements.

A short fixed-width parameter within its frame limit returns INVALID_ARGUMENT and leaves the connection usable.
