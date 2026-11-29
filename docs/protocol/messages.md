# Messages

`PUBLISH 'channel' message` on SET BLOCK, DELETE BLOCK or SET CHUNK publishes a message in the write's commit; see [Blocks](../reference/blocks/publish.md#publish).
The reply is the write's usual reply; a write that publishes always commits, even when its data are unchanged.
Inside a transaction the write stages the message and COMMIT publishes it; a transaction publishes at most one.
The change of that commit carries the message, see [WATCH](watch-and-durable-slots.md#watch-and-durable-slots), and a slot replays it from retained history.

The `messages` feature permits [PUBLISH](#messages) on writes and the `messages` element of change and chunks pushes; `limits.max_message_bytes` bounds a message.
