# Examples

These examples create `block_wallet`; use a server where that table does not exist.

```cql docs-check session=main
CREATE TABLE block_wallet (coins u16) CHUNK 2 x 2
SET BLOCK 0 0 IN block_wallet coins = COALESCE(coins, 0) + 5
SET BLOCK 0 0 IN block_wallet coins = coins - 3 IF coins >= 3
SET BLOCK 0 0 IN block_wallet coins = coins - 3 IF coins >= 3
SET BLOCK 0 0 IN block_wallet coins = coins - 3
DELETE BLOCK 0 0 FROM block_wallet IF coins = 2
```

```output
OK
1
2
error: CONDITION_FAILED current=2 reason=condition_failed the condition does not hold; nothing changed
error: OUT_OF_RANGE reason=out_of_range column coins does not hold -1: u16 holds 0..65535
3
```

[Expression reference index](../EXPRESSIONS.md)
