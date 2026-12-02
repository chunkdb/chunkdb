# Shared durability log

The table manifest incompat bit `0x10000` claims this log for its table epoch. This implementation admits an explicitly prepared writer in `fsync-wal` or `fsync-checkpoint` with an inactive standalone commit owner and exclusive process ownership. New tables omit the bit. Catalogs, read-only opens and offline verification refuse a marked table. The initial segment is published and synced with its directory before publishing the manifest bit. A missing claimed directory or segment, a linked segment or an unexpected directory entry is damage.

The log is `.chunkdb.durability/segment-0000000000000001` relative to the table directory. This implementation retains this one segment from byte zero and limits its length to the maximum signed stream offset. All integers are little-endian.

| Segment offset | Encoding | Value |
|---|---|---|
| 0 | 4 bytes | ASCII `CKDL` |
| 4 | u16 | Version 1 |
| 6 | u8 | Table dimensions |
| 7 | u8 | Zero |
| 8 | 16 bytes | Table epoch |
| 24 | u64 | Segment number 1 |
| 32 | u32 | Zero |
| 36 | u32 | CRC32 over bytes 0 through 35 |

Records are consecutive, starting at byte 40.

| Record offset | Encoding | Value |
|---|---|---|
| 0 | 4 bytes | ASCII `CKDR` |
| 4 | i64, i64, i64 | Regular chunk x, y and z. In 2D, z is zero. |
| 28 | u64 | Byte boundary from the beginning of the native WAL. Zero denotes its first frame and implies the native header. |
| 36 | u32 | Payload size, at most 256 MiB |
| 40 | u32 | CRC32 over bytes 0 through 39 of the record |
| 44 | payload size bytes | One complete ordinary [WAL frame](wal-frames.md), when the size is positive |
| 44 + payload size | u32 | CRC32 of the frame bytes, present only when the size is positive |

A record with zero payload size and zero boundary covers every preceding record for its coordinate. There is no payload or trailer. A checkpoint first syncs the native WAL and its required directories, then syncs the coverage record before replacing the replay base or removing the WAL. The next WAL for the same chunk may reuse the same byte offsets.

Startup checks the segment and finds the latest coverage record per chunk. A short final record header or body, or a failed frame-payload checksum at the segment end, is cut at the start of that record and the cut is synced. A complete record header with invalid framing, a body checksum failure before the end of the segment, or a checksum-valid invalid WAL frame refuses recovery.

In record order the writer checks each uncovered frame against the native WAL at its logged boundary. A byte-identical frame is skipped and its native artifact is tracked for a later barrier. A repair requires a checked prefix ending at the logged boundary, or interrupted creation or absence for the first frame. It refuses a different intact native frame at that offset. It restores the logged bytes, rebuilding the native header if necessary and preserving any bytes beyond the repaired range. It syncs the repaired native file and its directory entries before native WAL replay. Frames in an interrupted log record contribute no redo.
