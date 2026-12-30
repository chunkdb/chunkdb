# Retry a transaction

Use two [CLI shells](QUICK_START.md#2-connect-the-shell) on a fresh server. Complete steps 1–3 within the [transaction lifetime](TRANSACTIONS.md#limits), five seconds by default. For a manual walkthrough, start the server with `--txn-max-duration-ms 120000`.

## 1. Read in the first shell

```cql docs-check session=first
CREATE TABLE world (gold u16) CHUNK 2 x 2
SET BLOCK 0 0 IN world gold = 100
BEGIN
GET BLOCK 0 0 FROM world
```

```output
OK
1
OK
gold = 100
```

## 2. Write in the second shell

```cql docs-check session=second
SET BLOCK 0 0 IN world gold = 105
```

```output
2
```

## 3. Commit in the first shell

```cql docs-check session=first
SET BLOCK 0 0 IN world gold = 90
COMMIT
```

```output
(applies at COMMIT)
error: CONFLICT reason=chunk_changed a block the transaction read or wrote differs from its snapshot (the transaction ended and wrote nothing; run it again from BEGIN)
```

The conflicting commit writes nothing.
COMMIT closes the transaction even though it reports CONFLICT. When an earlier statement reports CONFLICT, direct clients need ROLLBACK or COMMIT to clear the aborted transaction. The CLI rolls it back automatically.

Two transactions can commit changes to different blocks in the same chunk.
For block statements, COMMIT compares presence and stored values with the original snapshot, including the exact bits of floating-point values.
A block changed and then restored to that same state can still pass the check.

GET CHUNK, SET CHUNK, SET CHUNKS, GET AREA, every GET BLOCKS form, AGGREGATE, [area writes](reference/chunks/area-writes.md), [COPY and MOVE](reference/chunks/copy-area.md) and expressions that read chunk columns depend on the original revisions of the chunks they cover, even if the values were restored.

## 4. Reread and recompute

```cql docs-check session=first
BEGIN
GET BLOCK 0 0 FROM world
SET BLOCK 0 0 IN world gold = 95
COMMIT
```

```output
OK
gold = 105
(applies at COMMIT)
3
```

## If it fails

- `chunk_changed`: reread every value and recompute; do not retry only COMMIT.
- `duration`: do less work between BEGIN and COMMIT.
- `history_limit`: close transactions promptly or increase the history budget.
- `table_changed`: refresh the schema before retrying.
- `snapshot_busy`: retry from BEGIN to take a new snapshot.

Bound retries in your application and report persistent conflicts to its caller.
A conflict means that nothing was written. To repeat a transaction whose reply was lost, use a [request ID](protocol/request-ids.md).
See [Transaction statements](reference/transactions/errors.md#errors) for the complete error behavior.
