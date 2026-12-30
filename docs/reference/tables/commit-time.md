# Commit time

A DEFAULT COMMIT_TIME column holds the time of the last commit that created the block or changed another of its values, in Unix milliseconds.
That time is the commit's `commit_time_ms` in the feed protocol and is shared by every block stamped in that commit, also when a transaction writes several tables.
A write that gives the column a value different from the stored one keeps that value and stamps other DEFAULT COMMIT_TIME columns it leaves unchanged.
A write that changes another value and gives this column its stored value, or omits it, stamps it with the commit time.
A write that leaves a block unchanged leaves its stored time as it is, even when the write commits to [publish a message](../blocks/publish.md#publish).
Deleting a block removes it with its time.
If a transaction deletes a block and creates it again, COMMIT compares it with the stored block. It stamps the column if another value differs, unless a write gave the column a value, and otherwise the block keeps its stored time.
SET BLOCK, SET CHUNK, area writes, SET CHUNKS, transactions and conditional writes all follow these rules.
[COPY and MOVE](../chunks/copy-area.md#columns) omit the column, so a copied or moved block takes the time of that commit.
APPLY preserves the column's stored value from the primary.
Inside a transaction, statements read the stored value, or zero for a new block, until COMMIT stamps the column.
RETURNING NEW of the column returns the stamped time, and is refused inside a transaction.
Checks see the stamped value: those that read the column run when a plain write or SET CHUNK is checked, and in a transaction at COMMIT rather than at the statement.
Blocks that existed before ADD COLUMN or SET DEFAULT COMMIT_TIME hold their stored value, zero for an added column, until their next change.

```cql docs-check session=times
CREATE TABLE seen (v u8, updated u64 DEFAULT COMMIT_TIME, expires u64 NULL) CHUNK 4 x 4 WITH expire_column = expires
ALTER TABLE seen SET expire_column = NULL
DROP TABLE seen
```

```output
OK
OK
OK
```

[Table reference index](../TABLES.md)
