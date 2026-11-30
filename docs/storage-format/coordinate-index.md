# Coordinate index and tombstones

The table's `chunkdb.index` is a checked `CKII` inventory listing only shards with retained index decisions.
Its 60-byte fixed header is magic, format tag `4:u16`, dimensions `u8`, pending-compaction flag `u8`, table identity (16 bytes), deletion floor `u64`, operation-through bound `u64`, shard count `u64`, monotonic nonzero generation `u64`, and header CRC32.
Each sorted unique shard entry contains its active large coordinates (`i64` each), committed log bytes `u64`, replacement bytes `u64`, and a 32-byte SHA-256 replacement digest.
A final CRC32 covers the header and all entries; entry count and total length are checked before streaming them.
Replacement fields are nonzero only for a pending compaction decision.

Each listed `L_<coordinates>/chunkdb.index` starts with `CKIX`, format tag `1:u16`, dimensions `u8`, zero `u8`, table identity, active large coordinates, and CRC32.
Records contain total length `u32`, kind `u8` (1 live, 2 deleted, 3 forget), a three-byte little-endian count field, active chunk coordinates, producing revision `u64`, time `u64`, schema revision `u64`, and CRC32.
The version 1 record has a zero count field. A version 2 live record stores `2` in bits 21–23 and the present-block count in bits 0–20, bounded by the table's blocks per chunk.
The versions have the same length. Deleted and forget records retain their version 1 encoding and imply zero present blocks. The reader also accepts counted live records in shard logs from earlier development builds.
The inventory's committed boundary must cover a complete valid header and whole records; a shorter log or any invalid record inside that boundary is damage.
Only unpublished bytes beyond an admitted boundary may be removed during recovery.
`L_<coordinates>/C_<coordinates>.count` consists of one CKIX header and one version 2 live record. The header binds the table identity and shard. The record binds the chunk coordinate in the filename, producing revision, time, schema and count. Writer checkpoints publish this file independently of the shard log and table inventory.
If a checkpoint writes an image whose present-block count differs from the latest stored count for that chunk, it syncs the image and its directory first, then atomically replaces the count file with a synced file and syncs the directory before removing or archiving the WAL. With no saved count, the comparison starts at zero. A nonzero count can be saved at the same revision as a legacy live record that has no count.
Startup rebuilds the live counts from committed images and WAL. When a count file or the latest counted hint in a listed or adoptable shard log matches the recovered revision, startup checks the count and time against the recovered state. A count file ahead of the recovered state is excluded from the checkpoint baseline. The next image checkpoint rebuilds it from the chunk, or collection removes it. `chunkdb_verify` checks counted records in the admitted log extent, including superseded hints, against a matching-revision image or final replayed state when available. Count files carry no replay authority and backups omit them. Only names beginning with `C_` and ending in `.count` designate chunk count files inside a shard.

Collection syncs a deleted record and publishes its committed inventory boundary before removing an empty chunk's count file, image or WAL.
A legacy live record without a count can be followed by a deleted record at the same revision and time with a newer schema. The writer checks that the committed chunk is empty under the current schema before publishing this transition.
The tombstone retains its producing version, time, and schema without allocating a user revision.
A later committed write resurrects it; GET CHUNK otherwise synthesizes an empty current-schema form with that retained identity.
Recovery validates the complete inventory, logs, and pending intents before changing owned artifacts.

Compaction first durably checkpoints current artifact and cached states so their WALs no longer depend on an older empty baseline.
It syncs every replacement shard and its parent before publishing a pending inventory containing exact lengths and SHA-256 digests.
That decision raises the cumulative deletion floor before any retained deletion disappears.
Recovery accepts an installed shard only if its complete structure, length, and digest match; otherwise it installs the checked staged replacement.
The final synced inventory clears the decision before staging cleanup.
Pending compaction refuses read-only opening, and uncertain decided failures fence serving until recovery.
