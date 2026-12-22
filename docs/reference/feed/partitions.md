# Partitions

```text
CREATE SLOT 'workers' ON feed_demo PARTITIONS 4
WATCH feed_demo SLOT 'workers' PARTITION 0, 1
WATCH feed_demo SLOT 'workers' PARTITION 2, 3
```

Run the two WATCH statements on separate connections. Each chunk's changes reach the watch holding its partition in revision order.

A chunk's partition never changes; it is a fixed hash of the chunk coordinates, given in [Storage format](../../storage-format/feed-slots.md#feed-slots-and-archives).
A change that touches chunks of several partitions reaches each watch with only its partitions' chunks, under the same revision. When the slot has areas, a chunk must also fall inside one of them.
A published message accompanies each matching fragment of its commit. Without AREA, the watch holding the publishing WAL frame's chunk can also receive the message when it keeps no data from the commit.
Schema, progress and resync events go to every watch.

Each partition keeps its own acknowledged position. `ACK r` raises each held position to at least `r`. Without AFTER the watch starts at the lowest saved position it holds and skips changes through each partition's own ACK. A [member watch](member-groups.md) also supplies GENERATION on every ACK.

SHOW SLOTS reports the lowest partition position in `acked`. That position controls history retention, `lag_revisions` and `retained_bytes`. If a partition falls behind and retained history exceeds `slot_max_bytes` (defaulted by `--slot-max-bytes`), the whole slot is lost.

A partition is held by one watch at a time. TAKEOVER reserves all requested partitions before replacing their holder. It returns SLOT_BUSY before replacing a watch if several watches hold the requested partitions or another takeover has reserved any of them.

A restore or SWAP TABLES marks every partition for resync. Without AFTER, a watch starts with resync while any assigned partition has that mark.

MIGRATE does not create partitioned slots.
A table's slot records hold at most 1024 slots in 1 MiB, and a partition takes 9 bytes of them, so about 450 slots of 256 partitions fill them; CREATE SLOT beyond that answers OUT_OF_RANGE.

[Feed reference index](../FEED.md)
