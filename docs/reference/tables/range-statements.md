# Statements on sharded tables

A sharded table is divided into ranges. A range is a box of chunk coordinates that belongs to one [replication group](../../REPLICATION.md), and a map says which one. Several tables can use one map, so a range holds the same chunks of all of them. [CREATE RANGE MAP](../server/cluster.md) makes a map, and no statement divides it yet.

A member answers a statement from one range of its group, or refuses it before it reads or writes anything. Only the leader of the group writes, as for every table.

## Name the range

The coordinates of a statement name its range. All chunks of GET, SET, DELETE, COPY, MOVE and AGGREGATE have to lie in one range, and so do all areas of WATCH. COPY and MOVE count the chunks that they read and those that they can write. For an area with a radius only the chunks within the radius count, and with WITHIN only those inside it. An area without a chunk is answered by any range.

A statement without coordinates names the range after the table:

```text
GET BLOCKS FROM table RANGE n WHERE condition
SCAN CHUNKS FROM table RANGE n [AREA ... | BLOCKS ...]
WATCH table RANGE n
CHECK TABLE table RANGE n
SHOW TABLE STATS table RANGE n
DESCRIBE table RANGE n
WATCH table RANGE n SLOT 'name'
COMPACT TOMBSTONES table RANGE n BEFORE revision
```

RANGE with coordinates checks that the chunks are in that range. The `epoch`, `revision`, `position` and counts in a reply belong to the range and say nothing about other ranges. AFTER in SCAN CHUNKS and GET AREA takes a coordinate, which can lie in another range.

DESCRIBE without RANGE shows the table: its columns, sizes, options and indexes, with `map` for the name of the map, `id` for the table, `definition` and `definition_key` for the number and the key of its [definition](#several-groups), and null for `epoch` and `revision`. Every group answers it, also without a range of the table. With RANGE it has `range` and the values of that range.

SHOW TABLES lists a sharded table once. SHOW SLOTS, SHOW TABLE STATS, SHOW STATUS and the reply of BACKUP show each range that the member has, with its number in `range`. SHOW SLOTS ON a sharded table is refused with `range_not_here` if the group serves no range of it. In the metrics a table has one sample, the sum of what this member has.

## Transactions

A transaction uses one range, or tables that are not sharded. Its first statement on a sharded table with coordinates or RANGE binds it to that range. The snapshot then has the tables of the map in this range only. DESCRIBE without RANGE binds nothing. If the range moves to another group before COMMIT, the transaction ends with `CONFLICT reason=range_moved` and has written nothing. COMMIT during a hand-over ends it with `CONFLICT reason=range_frozen`.

## Statements on a whole table

A sharded table has one definition in the whole cluster: its chunk size, columns, checks, options, indexes and slots. Each group keeps this definition, also without a range of the table, and a range that comes to a group later gets its table from it.

```text
CREATE TABLE [IF NOT EXISTS] table (...) [CHUNK ...] [WITH ...] IN MAP map [ID 'id']
DROP TABLE [IF EXISTS] table [ID 'id']
ALTER TABLE table [AT DEFINITION 'key'] ...
CREATE INDEX [IF NOT EXISTS] name ON table [AT DEFINITION 'key'] (column [PREFIX n])
DROP INDEX [IF EXISTS] name ON table [AT DEFINITION 'key']
CREATE SLOT [IF NOT EXISTS] 'name' ON table [AT DEFINITION 'key'] ...
DROP SLOT [IF EXISTS] 'name' ON table [AT DEFINITION 'key']
```

A statement changes the definition in one group and, in the same step, all parts that this group has, or it changes nothing. A check of stored values, such as ADD CHECK, reads all of these parts first. CREATE SLOT makes a slot with this name in each range, and each has its own positions, partitions and consumers.

CREATE TABLE makes an empty part in each range of the map that the group has. The name has at most 47 bytes. A map has at most 64 tables, and their chunk sizes can differ. The columns with their history, the options and the indexes of a sharded table take at most 1 MiB less 1 KiB. A table with three axes can use a map with two, which then does not divide the third axis. Options that the statement does not name have the built-in defaults, not those of the server flags.

CREATE INDEX reads all parts of the group one after another while the table takes reads and writes, and then publishes the index in all of them together. If one build fails, no part gets the index. DROP INDEX of its name and DROP TABLE end it, and every other change of the table is refused with `reason=index_build_in_progress` until it is done. The [capture limit](secondary-indexes.md) applies to each part, and all parts together capture at most 256 MiB on each member. A part that reaches a limit while it waits for the others is read again alone, at most three times. After that, or if a part reaches the limit while it is read, the statement ends with `reason=index_build_cancelled`, or with `index_build_failed` if this happened on another member.

### Several groups

Send each statement to every group of the cluster, one statement after another. The second one starts after every group has answered the first one with `OK`.

- `ID` is 32 hexadecimal digits that you draw once for the table. Give the same ID to every group. DROP TABLE removes only the table with this ID, and a repeat answers `OK`. An ID that was dropped never makes a table again, so a late CREATE TABLE does no harm. Each group remembers the IDs of the last 1,024 tables that it dropped, and the last 128 IDs that DROP TABLE IF EXISTS named and it never had. Do not send a CREATE TABLE again after that many later drops. DESCRIBE shows the ID as `id`.
- `AT DEFINITION` names the definition that the statement changes, by its key of 32 hexadecimal digits. DESCRIBE shows the present one as `definition_key`, and its number, which counts from 1, as `definition`. A group with this key makes the change. A group that has made it already answers `OK` and does nothing, so you can repeat a statement with the same text. Every other group refuses it with its own number and key. A statement that changes nothing, such as ADD COLUMN IF NOT EXISTS of a column that exists, leaves the definition as it is.
- CREATE SLOT with `AT DEFINITION` has to name the OWNER, because the users of your sessions can differ.

A cluster with more than one group refuses these statements without ID or AT DEFINITION. If one group refuses a change because of its stored values, change these values and repeat the statement there before you send another one. A range moves only between groups that have the same definitions.

### Groups that differ

After each statement the keys of all groups are the same. Compare them before you send the next one.

- A group with a lower number missed statements. Send them to it in their order.
- Two groups with the same number and different keys got different statements, for example from two tools at once. No statement repairs that, and no range moves between them. Create a new table with a new ID, copy the blocks to it and drop the old one in every group.

### Changes of ranges

While a range of the map is split or moved, all of these statements get `reason=range_busy`, and nothing changes. The same holds for COMPACT TOMBSTONES on one of its ranges and for the first WATCH that becomes the owner of a slot.

### Migrations

MIGRATE takes these statements as steps. The first step on each table names its definition, and the others on the table follow it. All steps together make one new definition. A migration changes sharded tables or other tables, not both. It changes at most 64 parts and 64 slots in them. CREATE TABLE ... IN MAP and DROP TABLE of a sharded table are migrations of their own, and a migration cannot drop a slot and create it again.

## Statements that do not work

ALTER TABLE ... RENAME TO, SWAP TABLES, RECOVER TABLE, WATCH ... REPLICATION, and CREATE SLOT or DROP SLOT with IF EPOCH are refused for a sharded table with `reason=sharded_table`. So is APPLY CATALOG from a source that has one. A copy between a sharded table and one that is not sharded, or of another map, gets `reason=cross_range`.

## Refusals

Each of these replies means that nothing was read or written.

| Error | When | What to do |
| --- | --- | --- |
| INVALID_ARGUMENT `reason=range_required` | The statement has neither coordinates nor RANGE. | Name the range. |
| INVALID_ARGUMENT `reason=cross_range` | The chunks lie in several ranges, outside the range of the statement, or outside that of the transaction. | Send one statement for each range. If your map has them in one range, it is old. |
| INVALID_ARGUMENT `reason=range_moved` | The range was divided or went to another group. | Put the ranges in `next` in its place and send the statement to them. |
| INVALID_ARGUMENT `reason=range_not_here` | The group does not have the range, or does not serve it yet, or the table was dropped and created again while the statement began. | Read the map again and retry after a pause. |
| INVALID_ARGUMENT `reason=range_busy` | A statement on the whole table, COMPACT TOMBSTONES or the first owner of a slot meets a split or a move in the map. CREATE INDEX can find one after its scans, too. | Repeat it after the end of that change. |
| INVALID_ARGUMENT `reason=definition_required` | The cluster has several groups, and the statement has no AT DEFINITION. `definition` and `key` are the present ones. | Name the definition and send the statement to every group. |
| INVALID_ARGUMENT `reason=other_definition` | The table has another definition here than the statement names. `definition` and `key` are the present ones. | See [Groups that differ](#groups-that-differ). |
| INVALID_ARGUMENT `reason=owner_required` | CREATE SLOT has AT DEFINITION and no OWNER. | Name the owner. |
| INVALID_ARGUMENT `reason=table_id_required` | The cluster has several groups, and CREATE TABLE or DROP TABLE has no ID. | Give every group the same ID. |
| INVALID_ARGUMENT `reason=other_table` | CREATE TABLE finds another table with the name or the ID, or its own table with another first definition. DROP TABLE names the ID of a table with another name. | Use another name, or a new ID. For DROP TABLE correct the name. |
| INVALID_ARGUMENT `reason=table_dropped` | The table with this ID was dropped. | Draw a new ID. |
| INVALID_ARGUMENT `reason=range_limit` | The change has more than 64 parts or 64 slots, the group would have more than 1,024 parts, or the records of the ranges would have more than 64 MiB. | Use several migrations, or fewer tables. |
| INVALID_ARGUMENT `reason=unknown_map` | CREATE TABLE names a map that this group does not know. | Check the name of the map. |
| INVALID_ARGUMENT `reason=other_map` | CREATE TABLE IF NOT EXISTS finds the table in another map. | Use another name. |
| INVALID_ARGUMENT `reason=not_sharded` | RANGE or AT DEFINITION follows the name of a table that is not sharded. | Leave it out. |
| BUSY `reason=range_frozen` | A write meets a range that is being handed over. `range` names it. Reads go on. | Send the write again. |
| CONFLICT `reason=range_frozen` | COMMIT meets a range that is being handed over. The transaction is gone. | Run the transaction again. |
| CONFLICT `reason=range_moved` | The range of the transaction went to another group. | Run the transaction again there. |

`range_moved` has these fields:

- `range`: the range that ended.
- `next`: one or two ranges, separated by a comma, each as `id@group@endpoint`. The group is its ID in 32 hex digits. The endpoint is empty if the member does not know one, which is normal for its own group.
- `axis` and `at`: only with two ranges. The axis is 0 for x, 1 for y and 2 for z. The first range in `next` has the chunk coordinates below `at`, the second one the rest.

[Table reference index](../TABLES.md)
