# Replication log

Each member of a [replication group](../reference/server/replication-group.md) keeps the entries of the group in its directory log. Integers are little-endian.

## Header

`chunkdb.replication.log` is a small checked file that is replaced atomically. It names the segments that are in force and the base, which is the position before their first entry.

| Order | Field |
|---|---|
| 1 | `CKRL` (4 bytes), version `5` (`u16`), reserved zero (`u16`) |
| 2 | Data-directory ID (16 bytes), [member digest](replication-membership.md) (32 bytes), SHA-256 of `chunkdb.replication.inventory` (32 bytes) |
| 3 | Base term and base index (`u64` each), [prefix digest](#prefix-digest) at the base (32 bytes) |
| 4 | Number of the first segment (`u64`) |
| 5 | Length of the base record (`u32`), then the base record |
| 6 | CRC32 of every preceding byte (`u32`) |

A new log has the base index 0, with a zero term and digest and no record. Entries start at index 1 and are contiguous, and their terms never go down. The record of a later base is an [election record](replication-membership.md#election-catalog-records) that names the members at the base. The entry at that position itself is gone. A directory copy from the leader installs such a base with a new, empty segment. Only development builds wrote other versions, and they are refused. Create such a group again.

The creation of a group can end with an empty log beside its [decision](replication-genesis.md). A published membership requires a valid log, and only it can take entries.

## Segments

`chunkdb.replication.segments/segment-<16 hex digits>` files are numbered without gaps from the first one that the header names. Each begins with `CKRS`, version `1` (`u16`), reserved zero (`u16`), the directory ID (16 bytes), the member digest (32 bytes), its number (`u64`), the index that precedes its first batch (`u64`) and a CRC32 (`u32`). Batches follow until the file has about 16 MiB. A larger batch still goes into one segment.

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

An entry of a statement that changes definitions begins with `CKMD`, version `2` (`u16`) and reserved zero (`u16`). Version 1 was never released, and no reader accepts it. Sections follow as in a write entry, in ascending type, and those below are marked as required. All of them take effect together, and an entry has at least one besides the header. It has at most 20 MiB.

| Type | Count | Contents |
|---|---|---|
| 1, header | 1 | Creation time in Unix milliseconds or 0 (`u64`), version floor or 0 (`u64`), user or empty (text) |
| 2, table | 0 to 64, by epoch | Change (`u16`: 1 creates, 2 alters, 3 drops), aspects of an ALTER (`u16`: bit 0 columns, checks and options, bit 1 indexes), epoch (16 bytes), revision of an ALTER (`u64`), schema version before and after an ALTER (`u64` each), name (text), length (`u32`) and bytes of the resulting [table manifest](table-manifest.md), empty for a DROP |
| 3, name | 0 to 2, by epoch | Epoch (16 bytes), old name and new name (text). Two tables exchange their names |
| 4, slot | 0 to 64, by epoch and name | Epoch (16 bytes), change (`u16`: 1 creates, 2 drops, 3 sets the owner), position (`u64`), name (text), length (`u32`) and bytes of a [`chunkdb.slots`](feed-slots.md) image with this slot alone and all positions 0, empty for a drop. For a new owner the slot has only its name and the owner |
| 5, users | 0 or 1 | SHA-256 of [`chunkdb.users`](users.md) before and after (32 bytes each), count (`u32`), then each user by name: name (text), flag (`u8`: 1 for a record, 0 for a removed user), length (`u32`) and bytes of the user's complete record as it follows the name in that file |
| 6, migration | 0 or 1 | Count of [ledger](named-migrations.md) records before this one (`u32`), application time in Unix milliseconds (`u64`), name and user (text), length (`u32`) and bytes of the statement |
| 7, features | 0 or 1 | Incompatible [feature bits](feature-flags.md) to set (`u32`), nonzero |
| 8, ranges | 0 or 1 | One complete [`CKMR` entry](ranges.md#log-entries), whose records ask for the parts that the entry creates and drops |

Fields that a table's change does not use are 0. The schema versions are equal when only options or indexes change. An ALTER takes one revision, or as many consecutive ones as it adds schema versions, and the entry has the last of them. New slots of the same table take theirs before that. The position of a slot change is the table revision that it takes, or 0. A new slot starts at that revision, so a creation always has one. The other two changes take none. A slot that one statement drops and creates again has only the creation.

The version floor lies above every version of a table that is dropped or renamed. An entry with such a change always has one. Each member raises the version floor of its [data directory](data-directory-manifest.md) to it before the name is free. A member also records exactly this floor as the [name floor](table-manifest.md) of a table that takes a new name.

A created table has exactly its manifest on every member. An ALTER takes from it only what its aspects name.

The digests of the users section are those of the whole file. The digest before is that of the file as it is, also in an older version, and must equal the one that the log reached before the entry. The digest after is that of the current encoding.

CREATE TABLE, ALTER TABLE and DROP TABLE write the header and one table section without the index aspect. A DROP adds the users section if a user has a grant on the table. A user statement writes the header and the users section. ALTER TABLE ... RENAME TO writes the header and one name section, and the users section if a user has a grant on the old name. SWAP TABLES writes the header and two name sections. ENABLE FEATURE writes the header and the features section with one bit. It can have the bits of `feed_slots`, `migrations`, `table_lineage`, `slot_filters`, `feature_activation`, `slot_partitions`, `messages`, `secondary_indexes`, `write_tags`, `catalog_apply` and `range_parts`. A member with an unknown bit in the entry refuses to append it. CREATE INDEX and DROP INDEX write an ALTER with the index aspect alone. CREATE SLOT, DROP SLOT and the first owner of a slot write the header and one slot section.

MIGRATE writes the header and the migration section, and beside it what its steps change: at most one created table, altered tables without the index aspect, created and dropped slots of tables that it does not create, and users. A table that ends as it was is not in the entry. MIGRATE with DROP TABLE has the dropped table alone, with the users section if a user has a grant on it. The [ledger](named-migrations.md) of every member has exactly the counted records before this one.

A change of ranges with their [parts](ranges.md#parts) writes the header, the ranges section, one table section for each part that comes or goes, the users section if a sharded table goes and a user has a grant on it, and the migration section for a MIGRATE that makes or drops the table.

A change of the [definition](ranges.md#definition) of sharded tables writes the header and the ranges section with their new records. If the columns, the options or the indexes change, it has one ALTER section for each part of the tables in a range that has not ended, and if slots come or go, one slot section for each of them in each of these parts. CREATE INDEX and DROP INDEX have the index aspect. A migration adds its section and the users section. Before a member stores the entry, it compares these ALTER sections with the records.

The table section of a part has no manifest, because the records after the entry have the definition. In its place a new part has the epoch of the part that it is a copy of, or nothing. An entry without the ranges section changes no part, except the owner of a slot.

A member refuses to append an entry with any other combination, because it cannot apply one.

## Slot progress entries

An entry that moves the positions of slots begins with `CKMS`, version `1` (`u16`), reserved zero (`u16`) and a table count (`u32`). It has at most 64 KiB.

| Order | Field of each table |
|---|---|
| 1 | Epoch (16 bytes) |
| 2 | Name (text) |
| 3 | Position count (`u32`), nonzero |
| 4 | Positions, each with the slot name (text), partition (`u16`, `0xffff` for the whole slot), flags (`u16`) and revision (`u64`) |

Tables ascend by epoch, positions by slot name and partition. Flag bit 0 marks a whole slot as lost by its size limit, and only then can the revision be 0. A position for the whole of a partitioned slot moves each partition that is behind it. A position never goes back, and one for a slot that is gone or lost changes nothing.

The leader writes at most one of these entries every 100 ms, and only when a slot has something to say. Positions that do not fit go into the next one.

## Range entries

An entry that begins with `CKMR` changes the [ranges of a cluster](ranges.md#log-entries) and no table. It needs the feature `range_parts`. Its digest before must be the one that the log reached, and a member refuses to append any other. The applying thread replaces `chunkdb.ranges` durably, and the file names the entry. So it needs no change marker, and a restart leaves alone what the file has already.

## Prefix digest

The prefix digest binds a position to everything before it. It starts at 32 zero bytes. That of a write, maintenance, definition, slot progress or range entry is SHA-256 over the ASCII domain `chunkdb replication applied prefix v2`, the preceding digest, the entry's term, index and length, and the SHA-256 of its payload. That of an election record is SHA-256 over the ASCII domain `chunkdb replication applied prefix v1`, the preceding digest, and the term, index, length and payload as in a batch.

## Together with the tables

Keep the header, the segments, the [applied position](replication-membership.md#applied-position-and-change-marker) and the tables together. The tables can hold part of later entries, and the next start applies the rest.
