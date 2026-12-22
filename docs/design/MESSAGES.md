# Application messages

A write or transaction can publish an application message that the change feed delivers in the same commit as its data. The server implements this for every table with the `messages` feature.
The supported forms are in [Blocks](../reference/blocks/publish.md#publish), [Protocol](../protocol/messages.md#messages) and [Storage format](../storage-format/wal-tlvs.md).

## Statement

SET BLOCK and DELETE BLOCK accept `PUBLISH 'channel' message` after any IF and RETURNING clauses. Each SET CHUNK form accepts it after any IF clause. TAG and then ID can follow it. Area writes and SET CHUNKS take no PUBLISH, so run them in a transaction with a write that does.

The channel is a quoted literal of 1 to 63 bytes matching `[a-z_][a-z0-9_.]*`, checked when the statement parses.
The message is a text or bytes literal or a `$n` parameter frame of 0 to 16384 bytes, `limits.max_message_bytes` in HELLO; NULL is refused.
The table needs the `messages` feature: new directories enable it, existing ones run `ENABLE FEATURE 'messages'`; without it the write is refused with `INVALID_ARGUMENT reason=feature_disabled` before it changes anything.

A commit publishes at most one message.
Inside a transaction any write may carry it and COMMIT publishes it; a second PUBLISH in the same transaction is refused and stages nothing.
A write whose IF condition or IF VERSION refuses it publishes nothing.
A write or transaction that publishes always commits: when its data are unchanged it still takes a revision, and its change has no blocks.

Without PUBLISH an unchanged block write can keep its old version. A first accepted [SET CHUNK BLOCKS](../reference/chunks/block-edits.md) establishes a version even if it only deletes absent blocks.

## WAL representation

The message is WAL TLV type 5, MESSAGE: channel length `u8`, the channel, then the message bytes.
It sits in the frame header's TLV area, so the header CRC covers it, and replay validates it with the rest of the frame before applying anything.
A frame holds at most one MESSAGE; collection frames hold none.
The TLV requires table incompat feature `messages` (`0x200`), so a build without it refuses the table instead of reading the TLV as damage.
The largest MESSAGE takes 4 + 1 + 63 + 16384 = 16452 bytes of the 65535-byte TLV area, which leaves room for SCHEMA, USER and a TAG.

A single-chunk write carries the message on its one frame.
A transaction carries it on its first frame in coordinate order; it is still one revision, so the feed merges its frames into one change with one message.
An unchanged write that publishes still logs a record, its unchanged presence or state: a frame needs a record, and replaying it changes nothing.

## Durability and replay

The message has exactly the durability of its frame, so a crash keeps or loses it with the data.
When a write uses relaxed WAL batching, its message waits in the same batch as its data.
Transaction COMMIT makes its message and data durable before acknowledging success in every durability mode.
Chunk recovery validates the TLV and ignores it for state.
An ordinary watch decodes it from the frame the write captured.
A slot replays messages from live and archived WALs, subject to the watch's filters, across restarts.
A checkpoint without slots drops the WAL and with it the message history, as it drops the history of row changes; backups contain no catch-up history.

## Feed

A change whose commit published a message has one more element after `chunk_changes`: `messages`, an array of `[channel, message]`.
A CHUNKS push likewise appends `messages` after `txn`.
A lagging CHUNKS watch never merges a push that carries a message with other pushes.
Other pushes keep their element count, so clients that read the elements they know keep working.
CHANNEL on WATCH or CREATE SLOT selects commits that publish on any of up to 64 quoted channel names. A matching change carries its message and the same data it would carry without CHANNEL.
AREA drops a change that keeps no data in its areas, with its message. The message belongs to the whole commit, so a transaction can keep its message when only a different chunk survives the AREA filter.
COLUMNS, NO BEFORE and CHUNKS shape the data of qualifying commits. A watch without AREA can receive a matching message even when its change has no blocks.
On a partitioned slot, each watch that keeps data from a commit receives its message. Without AREA, the watch holding the chunk of the WAL frame that carries the message can also receive it when it keeps no data. Live delivery and archive replay use the same rule.
Channel sets are ordered and deduplicated before use as projection keys or slot filters. A slot persists its set in the [slot records](../storage-format/feed-slots.md#feed-slots-and-archives) and applies it during live delivery and replay.
The archive reader walks a revision's frames in coordinate order. It reads the first frame's channel before collecting output for a filtered slot, and still validates and applies skipped frames to its replay state.
HELLO lists `messages` for publishing and `watch_channel` for filtering.

## Cost

A write without PUBLISH adds no bytes to its frame and reads one thread-local pointer.
Channel matching runs on the watch readers. Ordinary watches with the same channel set and other filters share the ring projection and its encoded frame.
