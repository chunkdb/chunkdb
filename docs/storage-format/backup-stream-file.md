# Backup stream file

The file is the concatenation of the nonempty [BACKUP STREAM bulk payloads](../protocol/backup-stream.md#backup-stream), in order. The server reads one fragment at a time from a validated private copy. Integers are little-endian.
The file begins only after a successful BACKUP STREAM start reply. A [connection-closing reply](../protocol/connection-closing-replies.md#connection-closing-replies) sent at admission is a protocol error frame outside the file.

1. Header `CKST`, version `1:u16`, reserved zero `u16`, creation Unix milliseconds `u64`, table count `u32`, file count `u32`.
2. One descriptor per table. Name length `u32`, name bytes, epoch (16 bytes), completed revision cut `u64`.
3. One frame per file. Path length `u32`, canonical relative path bytes, file length `u64`, and file CRC32 `u32`, followed by exactly that many contents bytes. File paths have at most 4096 bytes and must name a backup inventory artifact.
4. Trailer `CKBE` and a CRC32 `u32` over the header and all table and file descriptors in stream order. File contents have their own CRC32 and are omitted from the trailer digest. EOF follows the trailer.

The table cuts and inventory use the same rules and 1 GiB equivalent marker limit as a directory backup. This includes the canonical INACTIVE `chunkdb.groups.owner` when the source manifest claims it. Restore validates the checksums, trailer, EOF, exact inventory and storage against the cuts before publishing the new catalog.
The stream writer represents marked tables as native WAL tables. It clears the shared durability bit in the copied table manifest and chunk file headers. It copies the checked WAL prefix through the cut, discards recoverable crash tails and clears the shared durability flag in ordinary frames. Changed headers get new checksums. The copy keeps the table epoch, revisions and frame payloads. The stream reader also accepts earlier marked streams when their segment and settled record match the materialized cut. [Materialized backup cut](shared-durability-log.md#materialized-backup-cut)
