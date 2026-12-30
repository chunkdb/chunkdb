# Feed slots and archives

Durable slots keep their positions in `chunkdb.slots` and their history in [feed archives](feed-archives.md). WATCH REPLICATION adds no files. It uses a separate in-memory history under the ordinary feed's memory budget, with the WAL captures, schema history and coordinate-index decisions.

The CREATE SLOT and DROP SLOT epoch guard uses the 16-byte table epoch. Slot records have no per-creation receipt.

`chunkdb.slots` is at most 1 MiB, atomically replaced and file/directory synced in every durability mode:

1. `CKSL`, format tag `4:u16`, dimensions `u8`, header flags `u8`, table epoch (16 bytes).
2. Durable watermark `u64`, slot count `u32` (at most 1024).
3. Per slot, in order:
   - Name length `u8` (1 to 63), slot flags `u8`, projection count `u16` (0 to 1024), written revision `u64`, and name bytes.
   - If the slot's area flag is set, area count `u8` (1 to 64) when header flag `0x2` is set, followed by the areas (one area when the count is omitted), with each coordinate an `i64`.
   - Projection IDs (`u32` each), using the count in the slot prefix.
   - If header flag `0x8` is set, a channel list.
   - If the slot's owner flag is set, owner length `u8` (1 to 63) and owner bytes.
   - If header flag `0x4` is set, partition count `u16` (1 to 256), followed for counts of 2 or more by each partition's position `u64` and flags `u8`, in partition number order.
4. CRC32 over all preceding bytes.

Slot flags are `0x1` lost, `0x2` area, `0x4` projection, `0x8` NO BEFORE, `0x10` CHUNKS, `0x20` lost by a dropped projected column, `0x40` owner, and `0x80` resync, set by a restore, SWAP TABLES, or quarantine and never with `0x1`; the projection count is nonzero exactly with `0x4`.

Header flag `0x1` is the filter format; it permits the filter flags `0x2` through `0x20`, requires `slot_filters`, and stays set once written.
Header flag `0x2` requires `0x1`; a writer sets it only when a slot has several areas.
Header flag `0x4` is the partition format; it requires `slot_partitions` and stays set once written.
Header flag `0x8` adds a channel list to every slot and requires `0x1`. It is set when at least one slot has a channel filter.
The list has a count `u8` (0 to 64, zero for a slot without CHANNEL) followed by that many entries, each a length `u8` (1 to 63) and a channel name matching `[a-z_][a-z0-9_.]*`. Names are distinct and in lexical order.
With header flag `0x8` clear, every slot accepts all channels and no channel list bytes are stored.
When these flags are combined, the partition section still follows the owner at the end of every slot.
A partition count of 1 stores no positions in the partition section; partition flag `0x1` is resync and the other bits are zero.
CREATE SLOT refuses, with OUT_OF_RANGE, a slot that would take the file past 1024 slots or 1 MiB.
Slot creation counts 64 bytes of owner space for every ownerless record, including the new one. The reservation covers the owner length byte and a 63-byte user name and occupies no bytes in the file until binding.
Admission also counts the channel lists, including the zero count for any slot without CHANNEL when the file uses header flag `0x8`.
A first authenticated attach returns OUT_OF_RANGE if adding the owner would push the file past 1 MiB. The slot remains unowned.
A partitioned slot's written revision is the lowest partition position and its resync flag is set exactly when a partition's is; every position is at or below the watermark.
Member names, assignments, ACK generations and timeout reservations are process-local. A handoff uses the partition positions and flags in this record. Reopening starts with an empty group, fresh generation tokens, and the saved partition positions.
Chunk `(x, y, z)` (z is 0 in a two-dimensional table) is in partition `h % count`, where `h = m(m(m(x) ^ y) ^ z)` over the coordinates as `u64`, and `m(v)` is the SplitMix64 step: `v += 0x9e3779b97f4a7c15`, `v = (v ^ (v >> 30)) * 0xbf58476d1ce4e5b9`, `v = (v ^ (v >> 27)) * 0x94d049bb133111eb`, `v ^ (v >> 31)`, modulo 2^64.
The owner flag needs no header flag or feature bit.
The dimensions byte is 2 or 3 and must match the owning table.
An absent slot file starts with no slots. A symlink or reparse point at that name is rejected, including a dangling link.
Each area stores the first active signed coordinates followed by the last active coordinates (x, y and, in a three-dimensional table, z); endpoints must be ordered, and a slot's areas are distinct and ordered by their first and then their last coordinates, x before y before z.
Readers refuse other format tags and any header flags they do not recognize. Writers use tag 4.

Names are unique, 1–63 bytes matching `[a-z_][a-z0-9_]*`; every written revision is at or below the watermark, and epoch matches the table StoreId. Names that begin with `chunkdb_` are valid here, although users can no longer create them.
Owners are user names with the same rule. A slot without an owner records the user of its first authenticated attachment before the watch starts.
Live watch attachments and takeover reservations are held in memory.
Lost records remain visible with their loss flag; advancing/watching a lost slot refuses it, and explicit DROP removes it.

## Durable frontier publication

The first slot activation quiesces writers/maintenance/eviction and checkpoints preceding WALs before selecting a durable frontier.
Each later advance writes the durable watermark through the same atomic slot file replacement. Watches can use the new watermark after file and directory sync complete. See [the frontier pass interval](../durability/slot-handoffs.md#durable-slot-frontier).

A member of a replication group with synchronous writes does not replace the file for its frontier or for each position. The [log](replication-log.md#slot-progress-entries) has both. The member writes the positions that it has applied when it makes the table durable, after the WALs of the table and before each change of the table. The watermark of the file is then the applied revision at some earlier time. A member that opens the table starts its revisions above the watermark.

See [Feed archives](feed-archives.md) for archived checkpoint images and WALs.
