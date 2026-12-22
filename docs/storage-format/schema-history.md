# Schema area and history

Each schema begins with `schema_version:u64` (1–65536), `next_column_id:u32`, and `column_count:u32`, followed by that many columns.
The block domain has 1–1024 columns; the chunk domain permits 0–1024 columns.
Each column is encoded in this order:

| Field | Encoding |
|---|---|
| column ID | `u32`, unique, positive, below `next_column_id` |
| kind | `u8` (see [Column kinds](#column-kinds)) |
| size | `u32`: unsigned width 1–64; signed width 2–64; bool 1; floats 32/64; bits width 1–65535; text/bytes maximum 1–16777216 bytes |
| flags | `u8`: bit 0 nullable, bit 1 REQUIRED, bit 2 default present, bit 3 DEFAULT COMMIT_TIME; nullable and REQUIRED cannot both be set |
| name | length `u8`, then 1–63 bytes matching `[a-z_][a-z0-9_]*`, unique in the schema |
| default, only with bit 2 | length `u32`, then bytes: fixed value takes `ceil(width/8)` with unused bits zero; text is UTF-8; variable defaults fit the declared maximum |

Bit 3 is valid only on a block column of kind unsigned, size 64, not nullable, with bit 2 and an 8-byte zero default; writes replace that zero with the commit time.
The block domain needs at least one fixed-width column. Each domain has at most 65535 fixed-width bits per row.
Columns keep their IDs through renames and type changes; dropped IDs are not reused.

## Column kinds

| Value | Column kind |
|---|---|
| 1 | unsigned |
| 2 | signed |
| 3 | bool |
| 4 | f32 |
| 5 | f64 |
| 6 | bits |
| 7 | text |
| 8 | bytes |

## Schema history

After the columns are exactly `schema_version - 1` history steps, oldest first; step `k` produced schema version `k + 1`.
A step is `change_count:u32` (1–2048), then that many changes. Each change starts with `kind:u8`, followed by the fields below in the listed order.

### History change kinds

| Value | Change kind | Payload after kind byte |
|---|---|---|
| 1 | add | `position:u32`, encoded added column |
| 2 | drop | `position:u32`, encoded dropped column |
| 3 | rename | `position:u32`, encoded post-rename column, `old_name_length:u8, old_name` |
| 4 | type change | `position:u32`, encoded post-conversion column, previous encoded column, `conversion:u8` (0 exact, 1 clamp, 2 default, 3 truncate) |
| 5 | other-domain marker | none |
| 6 | attribute change (block columns only) | `position:u32`, encoded column, previous encoded column, which differs only in its flags and default |
| 7 | add check (block columns only) | `position:u32` (index in the check list), encoded check |
| 8 | drop check (block columns only) | `position:u32` (index in the check list), encoded check |

A check is `name_length:u8`, a name under the column-name rule, `expression_length:u32` (at most 16384) and the condition's UTF-8 text.
Both domains have the same revision. Each step changes one domain's columns or the block domain's checks. The other domain records the marker.

For column changes, position identifies the slot in the applicable column list.
Translating across an attribute change, a column that becomes nullable sets validity for every present block and stores empty text and bytes values as entries; one that stops being nullable drops validity and the entries of empty values.
Undoing steps reconstructs and validates every earlier schema used by stored chunks.
Undoing a rename also renames the column in the checks, so each version keeps the checks it had.
After the history, a schema whose current version has checks has `4:u8, check_count:u32` (1–64) and its checks, in order; without checks there is nothing.
An optional final 10-byte narrowing suffix is `1:u8, column_id:u32, target_kind:u8, target_size:u32`; without pending narrowing there is no suffix.
A DROP NULL check uses the same suffix with tag `2:u8` and the column's own kind and size; the column is nullable.
An ADD CHECK in progress is instead `3:u8` and an encoded check whose name no check of the table has.

While this suffix exists, writes to that column must fit both types, with tag 2 must not leave it NULL, and with tag 3 must leave no block for which the check is false; writer startup and RECOVER TABLE remove an interrupted suffix before opening the table.
Named migrations also record this suffix while they check stored values, and decide only if the table schema is unchanged since the check; redo does not depend on the suffix.
