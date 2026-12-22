# Packed chunk state

For `B = chunk_width * chunk_height * chunk_depth` blocks, each fixed column contributes `ceil(B * width/8)` value bytes followed, when nullable, by `ceil(B/8)` validity bytes.
These column sections appear in schema order; their sum is `payload_bytes`, at most 64 MiB.
Value `i` occupies bits `[i*width, (i+1)*width)`, least-significant bit first; signed values use two's complement, floats their IEEE 754 bits, and bool/unsigned/bits their bit values.
Validity bit `i = 1` means a nullable value exists.

The separate presence bitmap takes `ceil(B/8)` bytes; bit `i = 1` means that block is explicitly present, including an explicitly written all-zero block.
The stored fixed state is payload followed by presence; variable values are separate.
Absent blocks have zero value and validity bits; NULL values have zero value bits; all padding bits are zero.
A local block index is `local_x + chunk_width * (local_y + chunk_height * local_z)`, with local coordinates obtained by floor modulo, including for negative coordinates.

Bit `n` is bit `n % 8` of byte `n / 8`.
The CQL wire form has a checked `CKCF` header and section directory; see [Protocol](../protocol/chunk-form.md#chunk-form).
Chunk metadata is one separate row. Its nondefault values make an otherwise empty chunk populated.

## Variable values (VARS)

VARS is a sequence of `column_id:u32, block_index:u32, byte_length:u32, value:byte_length` entries, strictly ordered by `(column_id, block_index)` with no duplicates.
IDs identify text/bytes columns in the applicable schema.
Block indexes are below `B`, presence must be set, lengths fit the column maximum, and text bytes must be UTF-8.
Missing entries mean NULL for nullable columns and empty for other variable columns; non-nullable empty values are omitted.

An entry consumes `12 + byte_length` bytes toward the table's VARS limit; the hard maximum is 64 MiB per chunk.
Block variable values and chunk-metadata variable values share this limit; fixed metadata and directories do not count toward it.
The same encoding is used in images, chunk wire forms, and VAR_REPLACE records.

## Chunk metadata row

The row holds every chunk column of the schema: column count `u32`, then one 16-byte entry per column in ascending column-ID order, then the value bytes in the same order.

| Entry offset | Encoding | Value |
|---|---|---|
| 0 | u32 | Column ID |
| 4 | u16 | 1 for NULL, otherwise 0 |
| 6 | u16 | Zero |
| 8 | u32 | Offset of the value from the start of the row |
| 12 | u32 | Value length, zero for NULL |

A fixed-width value takes `ceil(width/8)` bytes with unused bits zero. A text or bytes value holds its bytes within the column maximum. A table without chunk columns has no row.
