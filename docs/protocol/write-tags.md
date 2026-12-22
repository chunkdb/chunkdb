# Write tags

`TAG $n` follows any IF or PUBLISH clause of SET BLOCK, DELETE BLOCK and every SET CHUNK form and, on block writes, any RETURNING clause. Only [ID](request-ids.md) comes after it. It is the final clause of [area writes and SET CHUNKS](area-writes.md). One tag applies to the whole commit.

The parameter is a bulk frame of 0 to 256 bytes. A NULL tag parameter receives INVALID_ARGUMENT. A declared frame length over 256 receives `PROTOCOL reason=parameter_frame_limit` and closes the connection before the body is read.
An explicit tag overrides the HELLO `default_tag` on a standalone write, including when the explicit tag is empty.
Inside a read-write transaction, `BEGIN TAG $n` takes precedence over the HELLO default, and plain BEGIN captures that default if supplied.
All its writes use this one tag. An explicit statement tag must match byte for byte, including presence. A mismatch receives INVALID_ARGUMENT and leaves the transaction open without staging the statement.
BEGIN READ ONLY takes no TAG clause and ignores the HELLO default.

An effective tag on a write requires the table's `write_tags` feature. Fresh directories enable it by default. If it is disabled, a write with an explicit tag receives `INVALID_ARGUMENT reason=feature_disabled` until an administrator runs `ENABLE FEATURE 'write_tags'`.

Tags do not change write replies or cause a commit on their own. They accompany successful changes in live delivery and durable-slot catch-up.

When the data directory has `write_tags` enabled, the applied `default_tag` appears in `options` as bulk bytes, including a zero-length value when explicitly supplied.
Before activation, HELLO reports a requested `default_tag` in `not_applied` with `reason=feature_disabled`. Reconnect after activation to apply it.
HELLO takes it as a text literal, hex byte literal, or binary parameter of at most 256 bytes. NULL is invalid.
