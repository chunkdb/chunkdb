# Slot partitions and consumer groups

Several consumers can share one slot, and the server implements both ways to do it: partitions chosen by hand and groups. The slot has a fixed number of partitions by chunk key, and each partition has its own acknowledged position.

## Rule

Every change of a chunk goes to the watch that holds the chunk's partition, in revision order.
Work is handed out by partition, never change by change: a partition is held by at most one watch at a time.
A partition's position is the revision through which its consumer acknowledged every change of the partition's chunks.

## Partitions

`CREATE SLOT 's' ON t ... PARTITIONS n` fixes n, 1 to 256, at creation; without PARTITIONS a slot has one partition.
The count never changes: to partition an existing consumer differently, create another slot.
A chunk's partition is `SplitMix64` of its coordinates modulo n (exact steps in [Feed slots and archives](../storage-format/feed-slots.md)), the same in every build and every process.
One change can touch chunks of several partitions; each watch receives the part of the change for its partitions, with the change's revision, time, user, tag and txn.
A watch receives a change if it keeps a block, chunk change or chunk form. When the slot specifies areas, each kept chunk must also fall inside at least one area. Every kept fragment carries the commit message, if present. A watch on a slot without areas can also receive a message with no data when it holds the partition of the chunk whose WAL frame carries the message. A partitioned CHUNKS watch sends every kept change under its own revision.
Schema, progress and resync pushes go to every watch of the slot.

## Watches

`WATCH t SLOT 's' PARTITION p[, p ...]` holds those partitions. A manual watch without PARTITION holds every partition. WATCH SLOT MEMBER requests an assignment from the group.
A watch whose partitions overlap another watch's gets SLOT_BUSY; TAKEOVER replaces the one watch holding them, after publishing its accepted ACK, and refuses when they are held by several watches.

Without AFTER, a watch starts at its lowest saved partition position and skips changes through each partition's own ACK. A manual watch can request a later start with AFTER. `ACK r` advances each held partition to at least `r`, up to the accepted start or the latest eligible position sent. Member ACKs also require GENERATION.

SHOW SLOTS `acked` is the lowest partition position, which history retention and `lag_revisions` use. Each `partitions` entry includes its saved `acked`, whether a watch is attached, and the live holder's `peer` and `last_ack_ms`.

A restore or SWAP TABLES marks every partition for resync. Without AFTER, a watch starts with resync if any assigned partition has the mark. An ACK past a partition's position clears its mark.

## Groups

`WATCH t SLOT 's' MEMBER 'worker' ACK TIMEOUT ms` opts into a group. Manual watches and groups use a slot at different times, so a manual watch cannot join a slot that a group holds.

For `n` available partitions and `m` members, each member gets `floor(n/m)` partitions, with `n % m` members getting one extra. Extras go to members with the largest previous shares, breaking ties by member name. Each member keeps its lowest-numbered partitions up to its quota, and deficits are filled in member-name order from the free partitions in number order. Disconnect reservations pin their partitions outside this calculation.
With a fixed quota each member can keep at most the smaller of its current share and its quota. An extra place increases that bound by one exactly when the old share exceeds the base quota. The algorithm grants those places first and keeps that many partitions, which minimizes the number of partitions that change owners from the preceding assignment.

Assignments and position floors are immutable for a WATCH generation. A membership change fences ACKs for each affected generation before a worker flushes its accepted positions. The old transport discards unsent frames and sends `[rebalance, epoch, revision]` before returning to statements, or closes if output is partial, pinned or blocked. A new watch cannot claim its assignment until the old transport has retired. Bytes already sent may arrive late, but their ACK cannot move a new generation's position.
The join's assignment is prepared before the statement decision and published under the group lock. The same lock serializes the choice between clean UNWATCH and a rebalance fence and supplies a single snapshot of ready holders to SHOW SLOTS.
The affected member uses the same name and timeout to rejoin, getting new `generation` and `partitions` fields. The generation token includes the table writer's incarnation. Each stream sends changes in revision order per partition, replaying the suffix above that partition's saved position.

UNWATCH leaves after the final ACK flush and transport retirement. An ACK timeout removes a member once the transport closes. An unexpected disconnect, including stalled queued output, preserves the share until ACK TIMEOUT has elapsed from detection unless rebalance or ACK expiry had already fenced the watch. A member that has stopped for rebalance has one timeout interval to rejoin. All these deadlines use the server's steady clock, and groups are rebuilt after restart from the existing saved positions.

## Format

`chunkdb.slots` has format tag 4. Header flag `0x4` marks the partition format, and then every slot record ends with its partition count `u16`, followed, for a count of 2 or more, by each partition's position `u64` and flags `u8` (`0x1` resync).
The slot's written revision is the lowest partition position and its resync flag is set when any partition has resync; a record that disagrees is damage.
The flag stays set once written, like the filter format flag. The partition section follows all filter and owner fields, including the counted area section when header flag `0x2` is also set. See [Storage format](../storage-format/feed-slots.md#feed-slots-and-archives).
The table feature `slot_partitions` (incompat bit 8, `0x100`) owns the partition format: CREATE SLOT with PARTITIONS 2 or more requires it, and a table whose records carry the flag without the feature is refused.

## Enabling it

Existing unpartitioned slots keep their layout until the first partitioned slot is created in the table. Then their records store a partition count of one, and their existing written revision and resync flag still apply.
New directories enable `slot_partitions`; an existing directory runs `ENABLE FEATURE 'slot_partitions'` (after `feature_activation`) before its first partitioned slot.
A build without the feature refuses a table that has it, so it never reads a partitioned record as an ordinary one; rollback restores a backup made before the bit was enabled.
MIGRATE does not take PARTITIONS: a migration's slot request has no partition count, and the statement is refused instead of creating an unpartitioned slot.

## Crash points

All partitions of all slots are in one record file, replaced atomically with file and directory sync: a crash leaves the previous or the next record, never some partitions of one flush.
An ACK that a crash loses was never written: its changes repeat after restart, as for an unpartitioned slot.
CREATE SLOT publishes the slot with every partition at the creation revision in one replace; a crash leaves the slot absent or complete.
A failure after the replace is visible returns `OUTCOME_UNKNOWN stage=slot_records` and fences the table.
Retention removes history only below the lowest partition position, after the record holding it is durable; a crash between the two keeps more history.
A partition without a consumer therefore holds the history of the whole slot, and past the retained byte limit the whole slot is lost, as one slow consumer of an unpartitioned slot loses it.
Backups keep every partition position at or below the cut; a restore sets every partition to the cut with resync.

## Limits

The records hold 1024 slots in 1 MiB and a partition takes 9 bytes, so about 450 slots of 256 partitions fill them; CREATE SLOT checks the whole file and refuses a slot that does not fit with OUT_OF_RANGE.
The catalog feed's slot record carries filters and owner, not the partition count.
