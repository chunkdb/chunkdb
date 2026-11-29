# Secondary indexes

Option 17 of `table.manifest` starts with an unsigned byte count from 1 to 16, then one definition per index.
A definition contains `id:u32`, `column_id:u32`, a `name_length:u8` and that many ASCII name bytes.
The id is in 1 through 16. Names match `[a-z_][a-z0-9_]*` and have at most 63 bytes. Both ids and names are unique within the table.
The column id names a fixed-width block column with an index key at most 256 bytes.
ENABLE FEATURE 'secondary_indexes' records incompatibility bit `0x1000` in the root manifest. The option and the same bit appear together in a table manifest and are removed there when its last index is dropped. Chunk-image and WAL headers omit the bit.
The 28-byte ownership record contains `CKXO`, the 16-byte epoch, the index id as a little-endian `u32`, and CRC32 over the first 24 bytes. The writer syncs it in a private directory before atomically publishing the numeric index slot.
DROP INDEX syncs removal of the definition before renaming the owned slot to a private directory. Both normal cleanup and startup sync the parent before erasing a retired directory's contents or owner. Private directories use `.chunkdb-index-<epoch hex>-<id>-creating` and `.chunkdb-index-<epoch hex>-<id>-removing`. Writer startup resumes creation for defined indexes and retires unlisted slots with matching ownership.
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

For fixed-width keys, every full data block has the same byte size. A lookup seeks by that stride and verifies a data block's CRC32 before using its first entry as a separator. Reads use the existing version 1 records.

A manifest larger than 448 bytes or whose epoch, dims, index id, column id or prefix differ from the table's, an index still building, or a listed run whose size, SHA-256, header, footer or chunk table does not check is rebuilt; the recorded schema version does not decide this.
The verifier checks each run’s block checksums, block index and order. It requires persisted coverage at or above the revision of each checkpoint image and each retained deletion boundary. It compares ordered entry digests at matching recovered revisions and validates WAL-only state by replay.
A run is written under a temporary name, synced, renamed and its directory synced before the manifest that lists it replaces the previous one the same way.
On writer open, the manifest records any higher generation found in an unlisted run before that run is removed.
A read-only table open loads the definitions without changing index files. The verifier opens validated runs read-only.
A run can hold entries with the same key, coordinates and block if their removal revisions differ.
A flush that would make more than 8 runs merges instead; flushes and merges drop entries removed at or before the oldest open snapshot's revision.
