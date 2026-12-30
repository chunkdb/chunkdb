# Ranges of a cluster

A cluster divides chunk space into ranges and gives each range to one [replication group](replication-membership.md). This page describes the records of the ranges, the file and the log entries that hold them, and the steps of a split or a move. The incompatible [feature bit](feature-flags.md) `range_parts` (`0x20000`) admits the file, the entry `CKMR` and the parts. Only a replication group can enable it. Statements make a [cluster and its maps](../reference/server/cluster.md) and [use ranges](../reference/tables/range-statements.md), but none splits or moves a range yet, and no server version writes or applies the entry `CKMI`.

Integers are little-endian, and signed ones are two's complement. A text is a length (`u8`) and that many bytes. A range ID and a change ID are `u64` and never 0. A cluster, a group and a table epoch have 16 bytes, not all zero.

## Map

A map divides the space over x and y, or over x, y and z. It is a binary tree. An inner node names an axis and a value: its lower child has the chunk coordinates below the value, its upper child has the rest. A leaf names a range and its group. Such a tree has no gap and no overlap. Both sides of a split have at least one coordinate, and a map has at most 4,096 ranges.

A map over two axes does not limit z, so a table with three axes can use it. A table with two axes cannot use a map over three. A map compares chunk coordinates only, so its tables can have different chunk sizes.

A range never changes its box or its group. A split or a move ends the range and begins one or two new ranges with new IDs.

## File

`chunkdb.ranges` holds what a member's group knows about ranges.

| Order | Field |
|---|---|
| 1 | `CKRM` (4 bytes), version `1` (`u16`), reserved zero (`u16`) |
| 2 | Data-directory ID (16 bytes) |
| 3 | Term and index of the last log entry that changed the records (`u64` each) |
| 4 | Records in ascending order of type and key |
| 5 | CRC32 of every preceding byte (`u32`) |

The file has at most 64 MiB, so the records have at most 44 bytes less. Without a cluster it has no records.

A member writes an empty file right before it sets the feature bit of its directory, so a directory with the bit always has the file. Only a joined member that waits for its first copy lacks it. The file is replaced atomically and synced before anything that follows from it. A member whose file is missing, damaged, of another directory or different from its log does not start.

## Records

| Order | Field |
|---|---|
| 1 | Type (`u16`), flags (`u16`): bit 0 marks a record that a reader must understand. The types below always have it |
| 2 | Length of the key (`u16`), length of the body (`u32`) |
| 3 | Key, body |

Numbers in a key have the highest byte first, so that keys sort as numbers do. Keys compare byte by byte.

| Type | Key | Body |
|---|---|---|
| 1 cluster | empty | Cluster ID, map group, own group, map version (`u64`), last range ID and last change ID (`u64` each), count of the changes of its table records and users (`u64`), reason why the group [stopped](#after-a-restart-of-a-whole-group) (text of at most 255 bytes, normally empty) |
| 2 group | group ID | Name (text), endpoint count (`u8`, 1 to 64), endpoints (texts), the highest ended change that the group took part in (`u64`), its count of changes of table records and users (`u64`), removed (`u8`, 0 or 1) |
| 3 map | name | Dimensions (`u8`), node count (`u16`), nodes in preorder |
| 4 table | name | Name of its map (text), then its [definition](#definition) |
| 5 change | change ID | Name of the map (text), dimensions (`u8`), the range as a part, target count (`u8`), targets as parts |
| 6 range | range ID | See [below](#a-range-of-the-group) |
| 7 dropped tables | empty | IDs of tables that were dropped (16 bytes each), the oldest first, 1 to 1,024. There is no record without one. A new ID takes the place of the oldest one when the list is full |
| 8 unknown tables | empty | The same, 1 to 128, for IDs that a DROP TABLE named and this group never had |

- A node is an axis (`u8`, 0 to 2) and a value (`i64`), or the byte 3, a range ID and a group ID.
- A box is the lowest and the highest coordinate, both included, each with one `i64` for each axis of the map. A part is a range ID, a group ID and a box.
- The map version, maps and changes exist only on the group that holds the maps. On another group the last three fields of a group record are 0, and the version is the highest one that the map group told it. The last IDs are those that the map group gave out. Another group has the highest ones that it took part in. The version starts at 1. An entry that changes a group, map or table record raises it by one, so it also rises when a split or a move is published.
- The own group says who owns the ranges. A directory that was restored under another group ID owns none of them.
- A group that is not the map group keeps only the group records that it needs to name the endpoints of new ranges.
- The names of maps, groups and tables follow the [rule for table names](directory-layout.md). A table name has at most 47 bytes, because the name of a part adds the range ID. Two groups never have the same name.
- An endpoint is a `chunks://` URI of at most 255 printable bytes, without credentials and without a path.
- A cluster has at most 256 groups, 64 maps and 512 open changes, and a map has at most 64 tables. A range is in one map and has at most one open change. A group has at most 16,384 range records, and it begins no import above 8,192.
- The last IDs that were given out are never below an ID in the records. A map that is built again has to go on above every range ID and every change ID that any group has. A group takes a repeated change ID for the change that it knows.

A body ends with optional extensions in ascending type order: type (`u16`), flags (`u16`), length (`u32`) and bytes. A reader refuses an unknown record or extension with flag bit 0. It keeps an unknown one without the flag and writes it again. It refuses every other flag bit, and more than 65,536 unknown records.

### Definition

Every group of the cluster has the record of a sharded table, also without a range of it. After the name of the map the record has:

| Order | Field |
|---|---|
| 1 | ID of the table (16 bytes). It is drawn once and is the same in every group. No two tables of the records have the same one |
| 2 | Number of the definition (`u64`), from 1. Each change adds 1 |
| 3 | Key of the definition before (16 bytes), or zeros for the first one |
| 4 | SHA-256 of the text of the statement that made this definition, or of all steps of a migration |
| 5 | SHA-256 of the first definition: of its fields 6 and 7 |
| 6 | Length (`u32`) and bytes of a [table manifest](table-manifest.md) with the geometry, the columns with their history, the options and the indexes. Its epoch is the table ID. It has only the feature bits `chunk_model` and, with an index, `secondary_indexes`, and nothing that belongs to one directory |
| 7 | Length (`u32`) and bytes of a [slot file](feed-slots.md) with the slots in ascending name order, or length 0 without a slot. Its epoch is the table ID, and every position is 0 |

A definition has one encoding, and a reader refuses any other. The key of a definition is the first 16 bytes of a SHA-256 over its number (`u64`) and the SHA-256 of its fields 6 and 7. A change of a migration with several steps is one definition. The ID of a table is in neither list, and no ID is in both.

A part adds fields of its own, so a definition leaves room for them: the manifest has at most 1 MiB less 1,024 bytes, and the slots 1 MiB less 96 bytes for each slot. Every part in a range that is importing, serving or frozen has the geometry, columns, options and indexes of the definition, and a member does not start otherwise. The part of a range that ended keeps the definition that it had then. The owner that a slot without one gets by its first watch belongs to one part and not to the definition.

### A range of the group

| Order | Field |
|---|---|
| 1 | Name of the map (text), dimensions (`u8`), box |
| 2 | State (`u8`): 1 importing, 2 serving, 3 frozen, 4 retired |
| 3 | Flags (`u8`): bit 0 when the map names the successors, bit 1 when the data is gone. Other bits are refused |
| 4 | Last change that the range took part in (`u64`), or 0 |
| 5 | Number of the last freeze (`u64`), or 0. |
| 6 | Range and group that it came from (`u64`, 16 bytes), or zeros |
| 7 | Where that range ended: count (`u8`), then table name (text), epoch and last revision (`u64`) for each table in ascending name order, at most 64. None once the data is gone |
| 8 | Where this range ends, in the same form. Only while it is frozen or retired |
| 9 | Successors: count (`u8`, 0 to 2) and parts |

Two ranges of the same map that are serving or frozen never have a chunk in common. An importing range can lie inside the range that it comes from.

## Parts

A group keeps the chunks that one range has of one table in a table directory of its own, a part. Its name is the name of the table, a dot and the range ID in 16 lowercase hexadecimal digits, for example `tables/world.0000000000000007`. No statement accepts such a name.

The [table manifest](table-manifest.md) of a part has the definition of its table, the feature bits of its directory, `range_parts` and option 19. The option never changes, also not in a restore.

| Order | Field of option 19 |
|---|---|
| 1 | Name of the map (text), dimensions (`u8`), range ID (`u64`) |
| 2 | Box |
| 3 | Epoch of the part that this one is a copy of (16 bytes), or zeros |

The records say which parts a group has: one for each table of the map in every range that is importing, serving or frozen. A retired range keeps the parts of the tables that it ends with until its data is gone. A frozen range names the end of each of its tables. No other table has the name of a sharded one.

So a part comes or goes only with the record that asks for it. A [definition entry](replication-log.md#definition-entries) has both: the complete `CKMR` entry in section 8, and each part that comes or goes. A new definition is such an entry too, with each part that gets it. `CKMR` as an entry of its own leaves every part and every table record in place. Before a member stores an entry it applies the records to those that its log reached, and refuses an entry whose parts are not the ones that the new records ask for. Only the epochs of parts that stay need the directories, so the leader alone compares them, before it stages the entry. A member does not start if its directories differ from the records.

A table goes while no range of its map changes. A retired range then still keeps its part of the table until its data is gone, and a later table of the name gets higher versions than that part has.

The parts of one transaction are in one range, and no table without a map is among them. The entry, the frames, the retained result and the feed name such a table by its own name, not by the name of the part. The name is unique in the transaction, and the epoch beside it names the part, also on a member that later has other ranges of the table.

The leader makes at most 1,024 parts in a group and 64 in one entry.

A group gives a part new revisions only while its own group ID is that of the cluster record and the range is serving. A write to a chunk outside the box is refused.

## Log entries

Both entries begin with their magic, version `1` (`u16`) and a reserved zero (`u16`). Sections follow, each with a type (`u16`), flags (`u16`), length (`u32`) and bytes. Flag bit 0 marks a section that a member must understand, and every other flag bit is refused. A section appears once. An entry has at most 20 MiB.

`CKMR` changes records. A definition entry can have it as a section. Section 1 has two SHA-256 digests, of all records before and after the entry. They cover the records as the file has them, without the header, because the header differs between members. Fields 6 and 7 of a definition, with their lengths, count as their own SHA-256 there. Section 2 has the changed records in their complete form. The records ascend as in the file, and the two digests differ. Flag bit 1 of a record removes it, and its body is empty then. A member whose records already have the second digest has applied the entry before.

`CKMI` copies a piece of one table into a new range.

| Section | Content |
|---|---|
| 1 header | Change ID (`u64`), epoch of the new part, revision of the cut (`u64`) |
| 2 chunks | For each chunk in ascending order: x, y, z (`i64` each), revision (`u64`), commit time in Unix milliseconds (`u64`), length (`u32`) and one complete [WAL frame](wal-frames.md). A deleted chunk has no frame |
| 3 end | Only in the last piece: deletion floor (`u64`) |

The header is required. An entry has at least one chunk or the end. A coordinate appears once, a revision is at least 1 and at most the cut, and the deletion floor is at most the cut. The cut is the revision of the source at which the piece was read. A new leader of the target can go on from another cut. The target then follows the source from the lowest cut of all pieces.

## Steps of a change

1. The map group commits the change with the IDs of the new ranges.
2. The group of the range records the change and the successors. From then on the tables of the map keep their definitions in this group. A target begins its copy only if it knows the same tables of the map with the same IDs, numbers and definitions. The groups of the new ranges then record them as importing, while the leader of the source says that this change is open with these successors.
3. Each target copies its box and follows the writes of the source.
4. The source freezes the range. The entry has a new freeze number and the last revision of each table, which is never below the one where the range began. Reads go on.
5. Each target records the freeze number once it has exactly these revisions.
6. The source retires the range when a quorum of every target has this record. This entry decides the change.
7. A target serves its range after a member of the source has shown the committed entry of step 6 for the same freeze number. New revisions start above the last one of the old range.
8. The map group replaces the range in the map and raises the version.
9. The source removes the data after the map is published and every new range serves. The record stays for clients with an older map, until 4,096 later ones exist.

Before step 6 the source can end a freeze or cancel the change, and the range goes on. A later freeze has another number, so a record of step 5 cannot count for it. After a cancel the targets remove their copies. Every answer about an open or finished change names its successors, and a target that is not among them never serves. A group answers another one only from committed records. A member that does not know a range or a change yet says so, and nothing follows from that answer.

## After a restart of a whole group

A group can come back with older files, for example after a restore of its disks, and then its records can claim a range that another group has by now. The group cannot see that by itself. So a group whose members all restarted asks the others before it serves a range. A cluster with one group asks nobody.

1. The leader asks the leader of the map group, which tells the ranges and the open changes of this group and the numbers in its group record.
2. It asks the other groups of each open change. A range whose targets have not all answered waits. The other ranges serve. The members know which changes are open, so a new leader asks only about those.
3. If nothing speaks against its records, the group goes on as after any crash.

A leader that gets such a question first forgets every plan, answer and report that it has from the asking group or that is still on its way. Then it commits everything in its own log, and only then it answers.

The group stops if an answer shows something that its records lack. No crash and no late message leads to that:

- a higher change that ended with this group, or a higher count of definitions
- a range that the maps give to this group
- the end of a change, or another owner of a range that serves here
- a copy of a range of this group for an unknown change, for a later freeze or with later writes, or one that serves already
- a hand-over to a copy that is not here, or changes that the source of a copy released because this group had them

An old table is no such sign. If the map group dropped a table that is still here, or has another one with its name, the group refuses statements on this table until the DROP TABLE arrives.

A stopped group serves none of its ranges, because they all share one log. It keeps all data, and the reason is in its cluster record.

If all members of the map group restarted, it first asks every group that is not removed. It stops if one of them knows a higher range ID, change ID or version. Before that it gives out no ID and answers no other group. A removed group stays in the records, so that it learns this when it returns. With the removal the version and the last IDs rise by 2^32, above everything that the group could know.
