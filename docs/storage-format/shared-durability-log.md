# Shared durability log

The table manifest incompat bit `0x10000` claims this log for its table epoch. This implementation admits an explicitly prepared standalone writer that acquires its own exclusive process lock and has an inactive standalone commit owner. Both the stored and requested durability modes must be synced modes (`fsync-wal` or `fsync-checkpoint`). New tables omit the bit. Catalog-managed, online read-only, relaxed, follower, multiple-process, and WAL-archive writer opens refuse marked tables. Offline `chunkdb_verify` checks a quiescent marked standalone table.

The log is `.chunkdb.durability/segment-0000000000000001` relative to the table directory. The initial segment and its directory are synced before publishing the manifest bit. The directory also admits the optional `settled` record and its unpublished `settled.tmp.*` regular files. A missing claimed directory or segment, a linked segment or settled record, or an unexpected directory entry is damage. This implementation retains this one segment from byte zero and limits its length to the maximum signed stream offset. All integers are little-endian.

| Segment offset | Encoding | Value |
|---|---|---|
| 0 | 4 bytes | ASCII `CKDL` |
| 4 | u16 | Version 2 |
| 6 | u8 | Table dimensions |
| 7 | u8 | Zero |
| 8 | 16 bytes | Table epoch |
| 24 | u64 | Segment number 1 |
| 32 | u32 | Zero |
| 36 | u32 | CRC32 over bytes 0 through 35 |

One or more consecutive groups may follow the 40-byte segment header. The 24-byte group header contains the fields below.

| Group header offset | Encoding | Value |
|---|---|---|
| 0 | 4 bytes | ASCII `CKDG` |
| 4 | u64 | Group header offset from the beginning of the segment |
| 12 | u64 | Number of record bytes in the group |
| 20 | u32 | CRC32 over bytes 0 through 19 of the group header |

The record bytes contain one or more consecutive records.

| Record offset | Encoding | Value |
|---|---|---|
| 0 | 4 bytes | ASCII `CKDR` |
| 4 | i64, i64, i64 | Regular chunk x, y and z. In 2D, z is zero. |
| 28 | u64 | Byte boundary from the beginning of the native WAL. Zero means the first frame starts immediately after the native header. |
| 36 | u32 | Payload size, at most 256 MiB |
| 40 | u32 | CRC32 over bytes 0 through 39 of the record |
| 44 | payload size bytes | One complete ordinary [WAL frame](wal-frames.md) with flag `0x2`, when the size is positive |

The 20-byte group footer begins immediately after the record bytes.

| Group footer offset | Encoding | Value |
|---|---|---|
| 0 | 4 bytes | ASCII `CKDE` |
| 4 | u64 | Group header offset from the beginning of the segment |
| 12 | u32 | CRC32 over the complete group header and all its record bytes |
| 16 | u32 | CRC32 over bytes 0 through 15 of the group footer |

A record with zero payload size and zero boundary covers every preceding record for its coordinate through the latest preceding shared revision. A checkpoint first syncs the native WAL and its required directories, then syncs the coverage record before replacing the replay base or removing the WAL. The next WAL for the same chunk may reuse the same byte offsets.

Startup checks complete groups in order. It discards an incomplete or checksum-invalid final group as a unit even if later bytes of that group survive. A damaged group followed by another checked group boundary, or an invalid record inside a checksum-valid group, refuses recovery. Writer recovery syncs the accepted segment prefix before allowing further appends.

For each native WAL, recovery merges uncovered redo at the logged offsets and validates the resulting frame boundaries. A byte-identical native frame needs no repair. A different intact frame at that offset is damage. A missing or interrupted header can be reconstructed when the first redo has no preceding data frame. Retained native-only frames are synced before further appends or use a previously synced rollback boundary. A complete native frame with flag `0x2` outside checkpoint coverage requires checked redo. An unmatched marked tail is discarded. Pending conditional and transaction rollback intents bound the native prefix and retain responsibility for their rejected suffixes.

Recovery writes the repaired ranges in place for a single-link WAL. A WAL with multiple links is repaired by one synced, bounded streaming replacement that preserves the pinned inode. Recovery syncs repaired files and their required directories before native replay. The verifier checks the same merged state and reports pending repair without writing either file.

## Settled prefix

The optional 60-byte `.chunkdb.durability/settled` record is atomically replaced and synced with its directory after crash recovery makes the accepted WAL prefixes durable and resolves native intents, or after a successful shutdown barrier. An open that finds a matching clean-close certificate does not replace it, so the certificate stays in place for the whole next session; a record that names an odd snapshot generation is refused. The writer starts redo at the settled cut, while `chunkdb_verify` scans the whole segment: a native WAL removed outside chunkdb after a clean close is reported by the verifier as pending repair, but the writer does not restore redo before the cut.

| Offset | Encoding | Value |
|---|---|---|
| 0 | 4 bytes | ASCII `CKDS` |
| 4 | u16 | Version 1 |
| 6 | u16 | Zero |
| 8 | 16 bytes | Table epoch |
| 24 | u64 | Segment number 1 |
| 32 | u64 | Segment offset immediately after the settled prefix |
| 40 | u64 | Inclusive table revision frontier through that cut |
| 48 | u64 | Zero for a recovery publication, or the expected even snapshot generation for a clean close |
| 56 | u32 | CRC32 over bytes 0 through 55 |

Writer recovery checks the cut against the segment header or the last group's envelope at that cut. It scans groups after the cut and recognizes previously settled marked native frames by revision. When the cut covers the segment and the certified even snapshot is the previous writer's durable snapshot generation, the writer skips the shared native-WAL reconciliation pass. Ordinary coordinate admission still runs. Without a clean-close certificate, recovery inspects native WALs for tentative tails even when the shared-log suffix is empty. Offline verification checks the complete retained segment.

Version 1 of the segment was a development format. This implementation refuses it.
