# Checkpoint images (`.chk`)

An image has the following fields, a section directory, a header checksum, then section bodies:

| Order | Field |
|---|---|
| 1 | `CHKIMAGE` (8 bytes), format tag `2:u16`, section count `u16` (at most 64) |
| 2 | dimensions `u8`, three zero bytes, three feature sets (`u32` each), table StoreId (16 bytes) |
| 3 | each active chunk coordinate (`i64`), nonzero revision (`u64`), commit time in Unix ms (`u64`) |
| 4 | section directory, one 16-byte entry per section |
| 5 | header CRC32 over everything preceding it |
| 6 | section bodies, in directory order, filling the remainder exactly |

A directory entry is `type:u16, flags:u16, stored_size:u32, raw_size:u32, raw_crc32:u32`.
Only flag bit 0 is defined: the body uses zrle; an uncompressed body has equal stored/raw sizes.
Types are strictly ascending, with no duplicates:

<!-- Next free image section type is 6. -->

| Type | Section | Raw body |
|---|---|---|
| 1 | PAYLOAD, required | fixed payload of the stored schema |
| 2 | PRESENCE, required | `ceil(B/8)` bytes |
| 3 | VARS, when entries exist | nonempty VARS encoding, at most 64 MiB |
| 4 | SCHEMA | schema version `u64`, never compressed |
| 5 | CHUNK_COLUMNS | complete metadata row, required when the stored chunk schema is nonempty |

Absent SCHEMA means version 1; writers include it when the schema version exceeds 1.
A schema beyond the table's current version is damage; section sizes are checked against the stored schema and table geometry before translation.
Ordinary sections are bounded at 64 MiB; the metadata section additionally permits its checked scalar directory and fixed values.
Stored file bytes and total raw section bytes are each bounded at 256 MiB, before decompression or body allocation.
Unknown sections remain subject to explicit feature ownership and byte limits.

The header is `64 + 8 * dims + 16 * section_count` bytes, including its checksum.
Readers accept compressed and uncompressed bodies regardless of the current compression option; writers leave SCHEMA uncompressed.

## zrle

```text
codec_id:u8 = 1, uncompressed_size:u32, token...
token = 0:u8, run_length:ULEB128                  zero bytes
      | 1:u8, run_length:ULEB128, literal bytes   literal bytes
```

The expected raw size comes from the section's validated size; declared and produced sizes must match it exactly.
Truncated/oversized varints, unknown token kinds, truncated literal runs, and output overruns are invalid.
The section CRC checks the decompressed bytes.
