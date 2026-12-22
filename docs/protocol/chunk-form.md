# Chunk form

All integers inside a form are little-endian.
The fixed 36-byte header is `CKCF`, `form_version:u16`, `flags:u16`, `chunk_version:u64`, `schema_version:u64`, `commit_time_ms:u64`, `section_count:u16`, and zero `reserved:u16`.
The form format tag is 1; flag 1 means projected block columns, and flag 2 means transaction-private state with zero producing version and time.
Each of at most 64 directory entries is `kind:u16`, zero `flags:u16`, `offset:u32`, and `length:u32`.
Kinds are strictly increasing, and section bodies are contiguous after the directory and fill the bulk value exactly.

<!-- Next free chunk form section kind is 8. -->

| Kind | Body |
| --- | --- |
| 1 Presence | One bit per block, lowest bit first, padded to a byte. |
| 2 Fixed values | Consecutive packed fixed-column arrays described by section 6. |
| 3 Null validity | One bit per block for each nullable fixed column, using section 6 offsets. |
| 4 Variable values | Entries `column_id:u32, block_index:u32, length:u32, bytes:length`. |
| 5 Chunk columns | Complete checked one-row metadata encoding. |
| 6 Block spans | `count:u32`, then fixed-column descriptors. |
| 7 Scale | `scale:u32`, `reduction:u16`, and zero `reserved:u16`. |

A block-span descriptor is six `u32` fields: stable column ID, width in bits, values offset, values length, validity offset, and validity length.
Offsets are relative to the corresponding fixed or validity body; a nonnullable descriptor has zero validity offset and length.
Descriptors follow the requested projection or schema order and cover each packed body exactly.
The local block index is `x + width * (y + height * z)`; inactive z is zero.
Section 7 marks a downsampled form from GET AREA or rectangular GET BLOCKS with SCALE. Its presence, values and spans describe samples, one per group of blocks, with width, height and active depth each divided by `scale`.
Its reductions are 1 MAX, 2 MIN, 3 MODE, 4 FIRST and 5 ANY; see [downsampled areas](../reference/chunks/downsampled-areas.md#downsampled-areas).
Padding bits are zero, and absent blocks contain no retained values.
Chunk-column bodies start with `count:u32` and a directory of `column_id:u32, null_flags:u16, reserved_zero:u16, offset:u32, length:u32` entries in stable-ID order.
Flag 1 means null; all other flag bits are invalid.
Offsets are relative to the metadata body, and values follow the complete directory contiguously.
Scalar value bytes use the [parameter encodings above](parameters.md); null values have no bytes.

Read clients validate the complete directory and may retain unknown sections or fixed types as opaque data.
SET CHUNK refuses unknown sections and section 7, and requires exactly the current schema and requested projection.
[SET CHUNKS](area-writes.md) checks each form the same way and requires full forms for all destinations.
A full write replaces both domains; a projected write preserves chunk metadata and unnamed continuing block values.
The server ignores supplied producing version and time and assigns its own committed identity.
SCHEMA_MISMATCH reports a different supplied schema revision.
GET CHUNK is null only when no producing identity remains; a tombstone produces an empty form with its retained identity.
