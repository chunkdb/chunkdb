# Messages

SET BLOCK, DELETE BLOCK and SET CHUNK accept [PUBLISH](../reference/blocks/publish.md). An accepted standalone write with PUBLISH commits even if its data are unchanged. A failed condition publishes nothing.

A transaction can stage one message. COMMIT publishes it and ROLLBACK discards it. [WATCH](watch-and-durable-slots.md) delivers messages with changes, and a slot can replay them from retained history.

The `messages` capability covers PUBLISH and the trailing `messages` field of change and chunks pushes. HELLO reports the per-message limit in `limits.max_message_bytes`.
