# Examples

Use a fresh data directory to reproduce the versions. Run each transaction within the [transaction lifetime](../../TRANSACTIONS.md#limits), five seconds by default.

```cql docs-check session=main
CREATE TABLE transfer_demo (gold u16) CHUNK 2 x 2
BEGIN
SET BLOCK 0 0 IN transfer_demo gold = 90
SET BLOCK 2 0 IN transfer_demo gold = 110
GET BLOCK 0 0 FROM transfer_demo
COMMIT
BEGIN
ROLLBACK
```

```output
OK
OK
(applies at COMMIT)
(applies at COMMIT)
gold = 90
1
OK
OK
```

A read-only transaction scans and aggregates the whole table at one snapshot:

```cql docs-check session=main
BEGIN READ ONLY
AGGREGATE AREA 0 0 TO 1 0 FROM transfer_demo SUM(gold)
SCAN CHUNKS FROM transfer_demo
COMMIT
```

```output
OK
sum(gold) = 200
chunks:
  1) [0, 0, 1]
  2) [1, 0, 1]
more = false
epoch = <epoch>
position = 1
retained_deletion_floor = 0
(nothing written)
```

[Transaction reference index](../TRANSACTION_STATEMENTS.md)
