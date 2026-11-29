# Publish

PUBLISH adds an application message to the write's commit, and the [change feed](../../CHANGE_FEED.md) delivers it in that commit's change.

```text
SET BLOCK 4 2 IN orders status = 2 PUBLISH 'orders.paid' $1
```

- The reply is the write's usual reply.
- A write that publishes always commits: when the block already holds these values, it still takes a new version, and its change has no blocks.
- A refused IF VERSION or IF condition publishes nothing.
- Inside a transaction the write stages the message and COMMIT publishes it with the transaction's one change; a transaction publishes at most one message.
- A watch with AREA receives the message only when it receives the change, that is when the change keeps a block or chunk change in its areas.

[Block reference index](../BLOCKS.md)
