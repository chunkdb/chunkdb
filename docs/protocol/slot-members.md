# Slot members

`WATCH t SLOT 's' MEMBER 'name' ACK TIMEOUT ms` joins a slot with at least two partitions. MEMBER takes a quoted slot-style name and disallows PARTITION, AFTER and TAKEOVER.

The timeout is 1 to 2147483647 milliseconds. Rejoin after rebalance with the same name and timeout, using the new generation for subsequent ACKs.

The reply is `{epoch, revision, generation, partitions}`. The generation is an opaque bulk string that identifies this WATCH and includes the table writer's incarnation. The `partitions` array contains the sorted, nonempty list of partition numbers the watch owns.
The watch starts at the lowest saved position among its assignments and skips entries at or below each partition's saved position. Each partition's changes stream in revision order.

For members, send `ACK revision GENERATION 'generation'`. Valid ACKs have no success reply and apply only to the partitions of that generation. A missing or mismatched generation on a live member watch, or any generation on a manual watch, receives `INVALID_ARGUMENT reason=slot_generation`. This also rejects a token from an earlier writer after a restart.
When a member's assignment changes, the server fences that generation against further ACKs, saves its accepted ACKs, discards unsent feed output, and sends the terminal push `[rebalance, epoch, revision]`. The revision is the lowest saved position of the finishing watch's partitions.
The connection returns to ordinary statements after the push. The server closes the connection if a partial frame or a pinned TLS write prevents a push at a frame boundary, or if the push cannot be sent immediately.
A queued rebalance still ends the old watch if the slot is dropped before the push is sent.
A joining watch enters its irreversible statement decision just before publishing the assignment and fencing any donor watches. Cancellation before that decision leaves the membership unchanged. After the decision, CANCEL returns false while the watch waits for the old transports to finish and their accepted ACKs to be saved.
The membership decision is in memory. An authenticated WATCH marks the catalog only when it binds the slot's first owner.
Already sent, unacknowledged mutations can replay from the new owner's saved partition position. The old generation cannot acknowledge them after the fence.

UNWATCH leaves the group. If UNWATCH takes effect before a concurrent rebalance fences the generation, the connection receives the remaining queued frames and OK. A successor waits for that transport to retire.
An ACK deadline expires from the time the oldest unacknowledged mutation was fully sent, using the server's monotonic clock. A live watch receives best-effort `TIMEOUT reason=ack_timeout` and leaves when its socket closes.
A member's transport closes when queued output makes no write progress for `--client-io-timeout-ms`, including within-share output. The deadline is suspended while the server pauses writes for rebalance.
Once the successful WATCH reply has been sent, a disconnect reserves the assignment for the ACK timeout from detection unless rebalance already fenced the generation or its ACK deadline already expired. This includes closure before the feed loop starts. A member returning from rebalance has the same timeout after the old stream ends to rejoin.
`SLOT_BUSY reason=member_busy` means the member name already has a watch or is reserved after a disconnect. `SLOT_BUSY reason=group_full` means there is no unreserved partition for a new member. Manual watches and member groups are mutually exclusive on the same slot. A manual watch of a slot with a group receives `SLOT_BUSY reason=group_active`.
Assignments and generations live in memory. A restart keeps the saved per-partition positions. See [Member groups](../reference/feed/member-groups.md#member-groups).

The `slot_members` feature advertises WATCH SLOT MEMBER, generation-qualified ACK, and the rebalance push.
