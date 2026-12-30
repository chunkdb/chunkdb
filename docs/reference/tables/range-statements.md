# Statements on sharded tables

A sharded table is divided into ranges. A range is a box of chunk coordinates that belongs to one [replication group](../../REPLICATION.md), and a map says which one. Several tables can use one map, so a range holds the same chunks of all of them. No statement makes a map or a sharded table yet.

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
```

RANGE with coordinates checks that the chunks are in that range. The `epoch`, `revision`, `position` and counts in a reply belong to the range and say nothing about other ranges. AFTER in SCAN CHUNKS and GET AREA takes a coordinate, which can lie in another range.

DESCRIBE without RANGE shows the table: its columns, sizes, options and indexes, with `map` for the name of the map and null for `epoch` and `revision`. With RANGE it adds `range` and has the values of that range.

SHOW TABLES lists a sharded table once. SHOW SLOTS, SHOW TABLE STATS, SHOW STATUS and the reply of BACKUP show each range that the member has, with its number in `range`. SHOW SLOTS ON a sharded table is refused with `range_not_here` if the group serves no range of it. In the metrics a table has one sample, the sum of what this member has.

## Transactions

A transaction uses one range, or tables that are not sharded. Its first statement on a sharded table with coordinates or RANGE binds it to that range. The snapshot then has the tables of the map in this range only. DESCRIBE without RANGE binds nothing. If the range moves to another group before COMMIT, the transaction ends with `CONFLICT reason=range_moved` and has written nothing. COMMIT during a hand-over ends it with `CONFLICT reason=range_frozen`.

## Statements that do not work

ALTER TABLE, DROP TABLE, CREATE INDEX, DROP INDEX, CREATE SLOT, DROP SLOT, WATCH with SLOT or REPLICATION, COMPACT TOMBSTONES, SWAP TABLES and a migration with such a step are refused for a sharded table with `reason=sharded_table`. So is APPLY CATALOG from a source that has one. A copy between a sharded table and one that is not sharded, or of another map, gets `reason=cross_range`.

## Refusals

Each of these replies means that nothing was read or written.

| Error | When | What to do |
| --- | --- | --- |
| INVALID_ARGUMENT `reason=range_required` | The statement has neither coordinates nor RANGE. | Name the range. |
| INVALID_ARGUMENT `reason=cross_range` | The chunks lie in several ranges, outside the range of the statement, or outside that of the transaction. | Send one statement for each range. If your map has them in one range, it is old. |
| INVALID_ARGUMENT `reason=range_moved` | The range was divided or went to another group. | Put the ranges in `next` in its place and send the statement to them. |
| INVALID_ARGUMENT `reason=range_not_here` | The group does not have the range, or does not serve it yet, or the table was dropped and created again while the statement began. | Read the map again and retry after a pause. |
| INVALID_ARGUMENT `reason=not_sharded` | RANGE follows the name of a table that is not sharded. | Leave out RANGE. |
| BUSY `reason=range_frozen` | A write meets a range that is being handed over. `range` names it. Reads go on. | Send the write again. |
| CONFLICT `reason=range_frozen` | COMMIT meets a range that is being handed over. The transaction is gone. | Run the transaction again. |
| CONFLICT `reason=range_moved` | The range of the transaction went to another group. | Run the transaction again there. |

`range_moved` has these fields:

- `range`: the range that ended.
- `next`: one or two ranges, separated by a comma, each as `id@group@endpoint`. The group is its ID in 32 hex digits. The endpoint is empty if the member does not know one, which is normal for its own group.
- `axis` and `at`: only with two ranges. The axis is 0 for x, 1 for y and 2 for z. The first range in `next` has the chunk coordinates below `at`, the second one the rest.

[Table reference index](../TABLES.md)
