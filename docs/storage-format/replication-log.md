# Segmented replication log

A member with [synchronous writes](../reference/server/replication-group.md#take-writes-with-a-quorum) keeps its directory log in version 4. The first start in that mode converts the [version 2 or 3 file](replication-membership.md#managed-directory-log). Integers are little-endian.

## Header

`chunkdb.replication.log` is a small checked file that is replaced atomically. It names the segments that are in force.

| Order | Field |
|---|---|
| 1 | `CKRL` (4 bytes), version `4` (`u16`), reserved zero (`u16`) |
| 2 | Data-directory ID (16 bytes), SHA-256 of the version 1 membership encoding (32 bytes), SHA-256 of `chunkdb.replication.inventory` (32 bytes) |
| 3 | Base index (`u64`) twice, reserved zero (`u32`), base term (`u64`) |
| 4 | The preceding prefix digest, genesis users digest, catalog flag and genesis catalog digest of a version 3 base |
| 5 | Length of the base record (`u32`), flag for a base that covers writes (`u8`), prefix digest at the base (32 bytes), number of the first segment (`u64`) |
| 6 | The base record |
| 7 | CRC32 of every preceding byte (`u32`) |

Without the flag the base record is the entry at the base, as in version 3. With the flag it is an [election record](replication-membership.md#election-catalog-records) that holds the voter configuration at the base, and the entry itself is gone. A directory copy from the leader installs such a base with a new, empty segment.

## Segments

`chunkdb.replication.segments/segment-<16 hex digits>` files are numbered without gaps from the first one that the header names. Each begins with `CKRS`, version `1` (`u16`), reserved zero (`u16`), the directory ID (16 bytes), the membership digest (32 bytes), its number (`u64`), the index that precedes its first batch (`u64`) and a CRC32 (`u32`). Batches follow until the file has about 16 MiB. A larger batch still goes into one segment.

| Order | Batch field |
|---|---|
| 1 | `CKRB` (4 bytes), version `1` (`u16`), reserved zero (`u16`) |
| 2 | Batch length in bytes (`u32`), entry count (`u32`), preceding index (`u64`), commit index hint (`u64`) |
| 3 | Entries, each with term (`u64`), index (`u64`), payload length (`u32`) and payload |
| 4 | CRC32 of every preceding byte of the batch (`u32`) |

A batch owns everything after its preceding index, so a batch that starts below the current end replaces that suffix. It cannot start below a commit index that an earlier batch carried. The commit index can name entries of the batch itself. An incomplete last batch is an interrupted append that was never acknowledged, and startup removes it when it replaces the last segment with a synced copy. Any other damage prevents startup. Segments before the first one that the header names have no owner, and startup removes them.

## Write entries

A write entry begins with `CKMW`, version `1` (`u16`) and reserved zero (`u16`). Sections follow, each with a type (`u16`), flags (`u16`), a length (`u32`) and its bytes. Flag bit 0 marks a section that a reader must understand. Text is a length (`u16`) and at most 255 bytes.

| Type | Contents |
|---|---|
| 1, commit | Transaction ID or 0 (`u64`), creation time in Unix milliseconds (`u64`), table count (`u32`), user (text), request flag (`u16`), and with a request its user (text), ID (length `u16` and bytes) and fingerprint (32 bytes) |
| 2, table | Epoch (16 bytes), revision or 0 for an unchanged table (`u64`), commit time (`u64`), chunk count (`u32`), name (text) |
| 3, chunk | Coordinates (three `i64`), preceding revision (`u64`), one complete [WAL frame](wal-tlvs.md) without a file header |

The commit comes first, then each table with its chunks. Tables ascend by epoch and chunks by coordinate. The preceding revision is 0 for a chunk without content. The first frame of each table also carries the write tag, the message and the tables of a transaction. An entry has at most 20 MiB and 512 tables.

## Maintenance entries

An entry that changes only what a table remembers about deleted chunks begins with `CKMX`, version `1` (`u16`) and reserved zero (`u16`).

| Order | Field |
|---|---|
| 1 | Table epoch (16 bytes) |
| 2 | Revision (`u64`), nonzero |
| 3 | Compaction bound (`u64`), or 0 for a collection |
| 4 | Collected chunk count (`u32`, at most 1,024), 0 for a compaction |
| 5 | Table name (text) |
| 6 | Collected chunks, each with coordinates (three `i64`), the version of its deletion (`u64`) and its commit time (`u64`) |

Chunks ascend by coordinate. Each one after the first takes the next revision. A compaction drops the tombstones below its bound, as `COMPACT TOMBSTONES` does, and always raises the deletion floor of the table to one less than the bound.

## Definition entries

An entry of CREATE TABLE, ALTER TABLE or DROP TABLE begins with `CKMD`, version `1` (`u16`) and the change (`u16`): 1 creates, 2 alters and 3 drops.

| Order | Field |
|---|---|
| 1 | Table epoch (16 bytes) |
| 2 | Revision (`u64`): of the change in the table's feed for an ALTER, a version floor for a DROP, 0 for a CREATE |
| 3 | Schema version before and after an ALTER (`u64` each), equal when only options change. 0 for the others |
| 4 | Table name (text) |
| 5 | Length (`u32`) and bytes of the resulting [table manifest](table-manifest.md), empty for a DROP |

A created table has exactly this manifest on every member. An ALTER takes the columns, checks and options from it. The floor of a DROP lies above every version of the dropped table, and each member raises the version floor of its [data directory](data-directory-manifest.md) to it before the table goes.

## Prefix digest

The prefix digest of a write, maintenance or definition entry is SHA-256 over the ASCII domain `chunkdb replication applied prefix v2`, the preceding digest, the entry's term, index and length, and the SHA-256 of its payload. Other entries keep the version 1 digest.

## Applied position

`chunkdb.replication.applied` keeps its format. In this mode it means that all tables and [retained request IDs](request-ids.md) are durable through its index. Keep it, the header, the segments and the tables together. The tables can hold part of later entries, and the next start applies the rest.
