# Secondary indexes

The index option of `table.manifest` starts with an unsigned byte count from 1 to 16, followed by one definition per index.
Option 17 stores `id:u32`, `column_id:u32`, `name_length:u8` and that many ASCII name bytes per definition. The column id names a fixed-width block column with an index key at most 256 bytes.
Option 18 stores `id:u32`, `column_id:u32`, `prefix:u32`, `name_length:u8` and that many ASCII name bytes. A nonzero prefix in 1 through 256 names the number of bytes from a `text` or `bytes` block column. A zero prefix names a fixed-width block column. Option 18 holds all definitions when at least one has a nonzero prefix. Only one index option can appear. After the last prefix index is dropped, remaining fixed-width definitions use option 17.
The id is in 1 through 16. Names match `[a-z_][a-z0-9_]*` and have at most 63 bytes. Both ids and names are unique within the table.
ENABLE FEATURE 'secondary_indexes' records incompatibility bit `0x1000` in the root manifest. The index option and the same bit appear together in a table manifest and are removed there when its last index is dropped. Chunk-image and WAL headers omit the bit.
The 28-byte ownership record contains `CKXO`, the 16-byte epoch, the index id as a little-endian `u32`, and CRC32 over the first 24 bytes. The writer syncs it in a private directory before atomically publishing the numeric index slot.
DROP INDEX syncs removal of the definition before renaming the owned slot to a private directory. Both normal cleanup and startup sync the parent before erasing a retired directory's contents or owner. Private directories use `.chunkdb-index-<epoch hex>-<id>-creating` and `.chunkdb-index-<epoch hex>-<id>-removing`. Writer startup resumes creation for defined indexes and retires unlisted slots with matching ownership.
While CREATE INDEX builds, the slot contains a building manifest and any captured runs. The scanner uses an owned workspace named `.chunkdb-index-<epoch hex>-<id>-building` under `indexes`. The workspace uses the same ownership record and run format as the slot. Before capture starts, the writer reserves the oldest generation for the scan and allows up to seven listed capture runs. The scanner syncs its base run at the reserved generation in the slot, then removes the workspace. The ready manifest lists the base last, behind any capture runs. The writer adds the definition to `table.manifest` after syncing the ready manifest. Writer startup cleans up the workspace and an owned slot with no published definition.
The default location is `indexes/<id>`. If a defined index's location exists but cannot prove ownership, the writer preserves it and records a new location before creating a replacement. The 44-byte file `indexes/.chunkdb-index-<epoch hex>-<id>-location` contains `CKXL`, the 16-byte table epoch, the slot id as a little-endian `u32`, a nonzero 16-byte location id, and CRC32 over the first 40 bytes. The location id selects `indexes/.chunkdb-index-<epoch hex>-<id>-replacement-<location hex>`. A record pointing to an absent directory is usable and can be followed by a rebuild. DROP retires the selected owned directory and leaves the mapping available for reuse of its slot.
An oversized mutation can create `spill-<generation>-<sequence>` files and an unlisted `run-<generation>` in the owned directory. The spill files are private sort input. Only the runs listed in the index manifest are loaded on restart. Writer recovery removes the spill files and unlisted runs, retaining the run generation floor.
Secondary index run generations are positive decimal values written without signs, whitespace or leading zeroes. Only canonical run names reserve generations.

The [secondary index component](../design/INDEXES.md) uses the recovered chunk coordinates and stored revisions to refresh stale chunk entries, and rebuilds from recovered images and WAL when its files cannot be trusted.
Integers are little-endian; coordinates are the table's active axes as two's-complement u64 values.

| File | Encoding |
| --- | --- |
| `manifest` | `CKXM`, version `1:u16`, reserved zero `u16`, table epoch (16 bytes), dims `u8`, state `u8` (1 building, 2 ready), reserved zero `u16`, index id `u32`, column id `u32`, prefix `u32`, schema version `u64`, generation `u64`, run count `u32` (at most 8), per run newest first its generation `u64`, bytes `u64` and SHA-256 (32 bytes), CRC32 over everything before it |
| `run-<generation>` header | `CKXR`, version `1:u16`, reserved zero `u16`, table epoch, dims `u8`, reserved zero `u8` and `u16`, index id, column id and prefix `u32`, schema version `u64`, generation `u64`, chunk count `u64`, CRC32 of the 64 bytes before it |
| chunk table | per chunk in ascending coordinates: coordinates, raw producing revision `u64` (0 for no known state), entry count `u32`; CRC32 of the table |
| entry blocks | per block: entry count `u32`, body bytes `u32`, body, CRC32 of the block before it; at most 512 entries or about 64 KiB each |
| entry | key length `u16`, key, coordinates, block index `u32`, removal revision `u64` (0 for a current entry); entries ascend by key bytes, coordinates and block index |
| block index | block count `u32`, per block its file offset `u64`, reserved zero `u32` and first entry, CRC32 |
| footer | chunk table, entry blocks and block index offsets `u64`, entry count `u64`, block count `u32`, `CKXE`, CRC32 of the 40 bytes before it |

With prefix `n`, the key encodes the first `min(n, value byte length)` bytes. Each `00` byte becomes `00 FF`. The sequence ends with `00 00` and is padded with zero bytes to `2n + 2` bytes, at most 514. The prefix can end within a UTF-8 character. Unsigned byte order on the encoded keys preserves unsigned byte order on the truncated values, with a shorter value first when its bytes match the beginning of a longer value. A present block with a non-NULL empty value has an all-zero key. NULL and absent blocks have no entry.

For fixed-width column keys and for prefix keys, every full data block in a run has the same byte size. A lookup seeks by that stride and verifies a data block's CRC32 before using its first entry as a separator. Both kinds use version 1 index manifests and runs. The prefix in their headers matches the table definition and is zero for a fixed-width column.

A manifest larger than 448 bytes or whose epoch, dims, index id, column id or prefix differ from the table's, an index still building, or a listed run whose size, SHA-256, header, footer or chunk table does not check is rebuilt; the recorded schema version does not decide this.
While hashing a prefix run, admission validates each data block's size and CRC32 and every key's length, escapes, terminator and padding. An invalid key triggers a rebuild.
The verifier checks each run’s block checksums, block index and order. It requires persisted coverage at or above the revision of each checkpoint image and each retained deletion boundary. It compares ordered entry digests at matching recovered revisions and validates WAL-only state by replay.
A run is written under a temporary name, synced, renamed and its directory synced before the manifest that lists it replaces the previous one the same way.
On writer open, the manifest records any higher generation found in an unlisted run before that run is removed.
A read-only table open loads the definitions without changing index files. The verifier opens validated runs read-only.
A run can hold entries with the same key, coordinates and block if their removal revisions differ.
A flush that would make more than 8 runs merges instead; flushes and merges drop entries removed at or before the oldest open snapshot's revision.
