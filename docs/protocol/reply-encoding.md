# Reply encoding

All RESP3 line prefixes end with CRLF; aggregates are followed by their encoded elements.

| Type | Encoding | Uses |
|---|---|---|
| Simple string | `+text` | OK, PONG, applied, skipped. |
| Error | `-ERR CODE key=value ... message` | Failed statement. |
| Integer | `:decimal` | Signed int64 values and unsigned values within that range. |
| Big number | `(decimal` | Exact integers outside the signed int64 range. |
| Double | `,decimal`, `,inf`, `,-inf`, `,nan` | Floating values. |
| Boolean | `#t`, `#f` | Boolean values. |
| Null | `_` | Absent block, unwritten chunk, NULL value, empty commit. |
| Bulk | `$length`, bytes, CRLF | Text, bytes, packed bits, chunk forms, metrics. |
| Array | `*count` | Rows, areas, lists. |
| Map | `%pair_count` | HELLO, DESCRIBE, scans, metadata records. |
| Push | `>count` | Change, schema and resync events. |
| Attribute | `\|pair_count` | Precedes the reply that it describes. Sent only with the HELLO option [`positions`](read-positions.md). |

Unsigned values may exceed signed int64 and use big numbers; decode values and metadata without signed truncation or floating-point rounding.

## Pipelined replies

The server may send several small replies together. Each request still executes in order. An ordinary error occupies one reply position and the next request can proceed under the normal session rules. A [connection-closing reply](connection-closing-replies.md#connection-closing-replies) ends the pipeline. A terminal framing error follows the replies to earlier requests.
