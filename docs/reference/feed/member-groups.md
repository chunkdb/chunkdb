# Member groups

Create a slot of two or more partitions.

```cql
CREATE SLOT 'workers' ON feed_demo PARTITIONS 4
```

Start one WATCH per worker connection using a unique member name. Run each statement on its own connection.

```cql
WATCH feed_demo SLOT 'workers' MEMBER 'worker_a' ACK TIMEOUT 30000
WATCH feed_demo SLOT 'workers' MEMBER 'worker_b' ACK TIMEOUT 30000
```

The server assigns the partitions. The WATCH reply contains `epoch`, `revision`, a bulk string `generation` and the sorted list `partitions`. Quote the generation from the latest WATCH reply in `ACK revision GENERATION 'token'`. Each writer incarnation uses fresh generations, so a buffered ACK from before a restart is rejected.
UNWATCH leaves the group. A watch with an unacknowledged mutation times out after the configured interval from the oldest fully sent mutation. If the connection drops first, the server reserves its assignment for the configured interval from detection of the disconnect. A disconnect detected after the ACK deadline ends the watch without a second reservation interval. Both deadlines use the server's monotonic clock. ACK TIMEOUT accepts 1 through 2147483647 milliseconds for members.
Pending member output has a write-progress deadline of `--client-io-timeout-ms`, even before the first mutation is fully sent. The server treats a stalled transport as a disconnect and suspends the deadline when it pauses writes for rebalance. A disconnect after a successful WATCH reply can reserve the member's share even before the server sends the first feed frame.

When a member's share changes, its old watch saves accepted ACKs and sends `[rebalance, epoch, revision]` before returning to ordinary statements. The revision is the lowest saved position of that watch's previous partitions. If the socket cannot send the push at a frame boundary immediately, it closes. Use the same member name and timeout to WATCH again within the timeout interval. A different timeout receives INVALID_ARGUMENT while the member is registered. Its next WATCH identifies its current assignment and generation.

One watch owns a partition at a time. The new watch starts from the saved position of each partition and sees that partition's changes in increasing revision order. Unacknowledged changes can replay, including on partitions the member keeps. ACKs from the old watch cannot advance the new watch.
The group keeps its assignments in memory. After restart, workers join again and resume from the persisted per-partition positions. They do the same on the new leader of a [replication group](slot-delivery.md#in-a-replication-group). There a worker that lost its connection can leave its last ACKs behind, and their changes come again.
Manual watches and group members use a slot at different times. The number of members is bounded by the partitions available to the group. A disconnected reservation can temporarily reduce that capacity. SHOW SLOTS reports saved positions and live holders, so a reserved partition can appear unattached.

[Feed reference index](../FEED.md)
