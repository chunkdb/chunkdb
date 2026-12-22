# Frames and records

| Order | Field |
|---|---|
| 1 | `FRM2` (4 bytes) |
| 2 | revision `u64`, commit time in Unix ms `u64` |
| 3 | flags `u16`, TLV-area size `u16`, record count `u32` (positive), record-body size `u32` |
| 4 | TLV area: repeated `type:u16, length:u16, value:length` |
| 5 | header CRC32 over fields 2–4, excluding magic |
| 6 | records: repeated `type:u8, size:u32, body:size`, filling the declared record-body size |
| 7 | CRC32 over all bytes of the records |

Flags are normally zero. Bit 0 denotes an empty-collection maintenance frame and requires the feed-slots feature. Bit 1 (`0x2`) marks an ordinary frame staged through the [shared durability log](shared-durability-log.md) and requires `shared_durability_log`. Recovery admits a marked native frame through checkpoint coverage, the applicable settled revision frontier, or a checked redo group. Only one flag may be set. A marked frame cannot carry a GROUP TLV. Other bits are invalid.

Collection frames have no TAG and zero spans for the full payload/presence.
They have an empty VAR_REPLACE when the schema has variable columns.
Archives apply them without an extra user change.

| Type | Record body |
|---|---|
| 1 SPAN | `offset:u32` followed by at least one state byte |
| 2 VAR_PUT | one VARS entry |
| 3 VAR_DEL | `column_id:u32, block_index:u32` |
| 4 VAR_REPLACE | complete VARS encoding, possibly empty |
| 5 CHUNK_COLUMNS | complete checked [metadata row](packed-chunk-state.md#chunk-metadata-row), at most once per frame |

A SPAN is wholly within payload, wholly within presence, or covers the complete fixed state; full replacement uses separate payload and presence spans.
Variable records require variable columns; PUT/DEL keys are strictly increasing, or one REPLACE appears without PUT/DEL.
PUT overwrites a value, DEL removes it if present, and REPLACE replaces all variable values.
Every record, frame checksum, metadata field, and bound is validated before any part of that frame is applied.
A complete frame is bounded at 256 MiB before allocation.
Block and metadata changes within one frame share its producing identity and commit time.
Tables without chunk columns emit no metadata record.

Frame revisions strictly increase; times within a chunk/store instance do not decrease.
An already known producing revision must retain its exact original time, including a retained tombstone overlapped by a newer image.
Frames at or below an image's revision are validated and skipped, since their effects are already represented by the image.
Frames use their declared schema.
Replay translates forward between schema versions, then to the table’s current version.

Backward schema order or an unknown future version is damage.
Translation preserves presence, adds defaults/NULL/zero for added columns in present blocks, drops removed columns, and uses the history's conversion for changed types.
Clamp selects the nearest representable value; default uses DEFAULT, otherwise NULL or zero/empty; truncate retains leading bits/bytes and stops text at a UTF-8 boundary.
The final variable state must obey the VARS presence, type, ordering, UTF-8, and size rules.

See [WAL metadata TLVs](wal-tlvs.md) for the frame’s metadata area.
