# Examples

Use a fresh data directory to reproduce the versions shown for `block_demo`.

```cql docs-check session=main
CREATE TABLE block_demo (kind u8, name text(16) NULL) CHUNK 2 x 2
SET BLOCK 0 0 IN block_demo kind = 1, name = 'grass'
GET BLOCK 0 0 FROM block_demo
GET BLOCK 0 0 FROM block_demo COLUMNS name
DELETE BLOCK 0 0 FROM block_demo
GET BLOCK 0 0 FROM block_demo
```

```output
OK
1
kind = 1
name = 'grass'
name = 'grass'
2
NULL
```

[Block reference index](../BLOCKS.md)
