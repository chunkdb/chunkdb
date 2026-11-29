# Partitions

```text
CREATE SLOT 'workers' ON feed_demo PARTITIONS 4
WATCH feed_demo SLOT 'workers' PARTITION 0, 1
WATCH feed_demo SLOT 'workers' PARTITION 2, 3
```

A partitioned slot lets several consumers share one slot: each change of a chunk goes to the watch holding the chunk's partition, in revision order.
A chunk's partition never changes; it is a fixed hash of the chunk coordinates, given in [Storage format](../../storage-format/feed-slots.md#feed-slots-and-archives).
A change that touches chunks of several partitions reaches each watch with only its partitions' chunks, under the same revision. When the slot has areas, a chunk must also fall inside one of them.
A published message accompanies each matching fragment of its commit. Without AREA, the watch holding the publishing WAL frame's chunk can also receive the message when it keeps no data from the commit.
Schema, progress and resync events go to every watch.
Each partition keeps its own acknowledged position. `ACK r` raises every held partition's position to at least `r`. A watch starts at the lowest position of its partitions and skips each partition's changes at or below its position.
SHOW SLOTS `acked` is the lowest partition position; history is retained from it, and `lag_revisions` and `retained_bytes` count from it.
A partition that no watch acknowledges therefore holds history for the whole slot: once that history exceeds the slot's retained byte limit (`--slot-max-bytes`), the whole slot is lost.
A partition is held by one watch at a time. TAKEOVER reserves all requested partitions before replacing their holder. It returns SLOT_BUSY before replacing a watch if several watches hold the requested partitions or another takeover has reserved any of them.
A restore or SWAP TABLES marks every partition to resync; a watch starts with resync while any of its partitions has the mark.
MIGRATE does not create partitioned slots.
A table's slot records hold at most 1024 slots in 1 MiB, and a partition takes 9 bytes of them, so about 450 slots of 256 partitions fill them; CREATE SLOT beyond that answers OUT_OF_RANGE.

[Feed reference index](../FEED.md)
