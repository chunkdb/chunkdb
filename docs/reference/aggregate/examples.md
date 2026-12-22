# Examples

These examples create `aggregate_demo`; use a server where that table does not exist.

```cql docs-check session=main
CREATE TABLE aggregate_demo (height i16, depth f64 NULL) CHUNK 2 x 2
SET BLOCK 0 0 IN aggregate_demo height = 12, depth = 1.5
SET BLOCK 1 0 IN aggregate_demo height = 5
SET BLOCK 2 0 IN aggregate_demo height = -3, depth = 0.5
AGGREGATE AREA 0 0 TO 1 0 FROM aggregate_demo COUNT(*), SUM(height), MIN(height), MAX(depth), AVG(depth)
AGGREGATE AREA 0 0 TO 1 0 FROM aggregate_demo COUNT(*), SUM(height) BY CHUNK
AGGREGATE AREA 0 0 TO 1 0 FROM aggregate_demo COUNT(*), AVG(height) WHERE depth IS NOT NULL
```

```output
OK
1
2
3
count(*) = 3
sum(height) = 14
min(height) = -3
max(depth) = 1.5
avg(depth) = 1
1) [0, 0, 2, 17]
2) [1, 0, 1, -3]
count(*) = 2
avg(height) = 4.5
```

[Aggregate reference index](../AGGREGATE.md)
