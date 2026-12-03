# Backup stream file

The file is the concatenation of the nonempty [BACKUP STREAM bulk payloads](../protocol/backup-stream.md#backup-stream), in order. The server reads one fragment at a time from a validated private copy. Integers are little-endian.
The file begins only after a successful BACKUP STREAM start reply. A [connection-closing reply](../protocol/connection-closing-replies.md#connection-closing-replies) sent at admission is a protocol error frame outside the file.

1. Header `CKST`, version `1:u16`, reserved zero `u16`, creation Unix milliseconds `u64`, table count `u32`, file count `u32`.
2. One descriptor per table. Name length `u32`, name bytes, epoch (16 bytes), completed revision cut `u64`.
3. One frame per file. Path length `u32`, canonical relative path bytes, file length `u64`, and file CRC32 `u32`, followed by exactly that many contents bytes. File paths have at most 4096 bytes and must name a backup inventory artifact.
4. Trailer `CKBE` and a CRC32 `u32` over the header and all table and file descriptors in stream order. File contents have their own CRC32 and are omitted from the trailer digest. EOF follows the trailer.

The table cuts and inventory use the same rules and 1 GiB equivalent marker limit as a directory backup. This includes the canonical INACTIVE `chunkdb.groups.owner` when the source manifest claims it. Restore validates the checksums, trailer, EOF, exact inventory and storage against the cuts before publishing the new catalog.
For a marked table, the allowed paths under `tables/<table>/.chunkdb.durability/` are `settled` and one of `segment-0000000000000001` or `segment-0000000000000002`. Restore checks that the exact pair matches the table's materialized cut. [Materialized backup cut](shared-durability-log.md#materialized-backup-cut)
