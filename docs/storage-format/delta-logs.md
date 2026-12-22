# Delta logs (`.wal`)

A WAL begins with a `48 + 8 * dims` byte header.
It contains `CHKWALOG` (8 bytes), format tag `2:u16`, reserved zero `u16`, dimensions `u8`, three zero bytes, and three feature sets (`u32` each).
Then come table StoreId (16 bytes), each active chunk coordinate (`i64`), and CRC32 over all preceding header bytes.
The writer creates the header in one append; the body consists of mutation frames.
An eviction that flushes a batch through a temporary stream checks the close before completing the flush. If the write or close fails, the writer retains the batch and attempts to restore the previous WAL extent.

One frame represents a block mutation, a whole-chunk mutation, or one written chunk of a transaction.

Pipelined statements follow the same WAL and transaction record rules as individually submitted statements. Reply batches apply to the [network transport](../protocol/reply-encoding.md#pipelined-replies).

See [Frames and records](wal-frames.md), [WAL metadata TLVs](wal-tlvs.md), and [Live-WAL recovery](wal-recovery.md).
