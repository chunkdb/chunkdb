# Write tags

A write tag is up to 256 bytes that a client attaches to a commit, for example to recognize its own changes in the feed. [Change pushes](watch-and-durable-slots.md) carry it, live and from a durable slot. [Replication pushes](watch-replication.md) carry it to followers, which keep it. Tags do not change write replies or cause a commit on their own.

```text
SET BLOCK 4 2 IN orders status = 2 TAG $1
```

`TAG $n` follows any IF, RETURNING and PUBLISH clause of SET BLOCK, DELETE BLOCK and every SET CHUNK form. Only [ID](request-ids.md) comes after it. It is the final clause of [area writes, COPY, MOVE and SET CHUNKS](area-writes.md). One tag applies to the whole commit.

The parameter is a bulk frame of 0 to 256 bytes. A NULL tag returns INVALID_ARGUMENT. A longer frame receives `PROTOCOL reason=parameter_frame_limit` and closes the connection.

## Default tag

The HELLO option `default_tag` sets the tag of every write on the connection that has none of its own. An explicit tag overrides it, also when the explicit tag is empty.
HELLO takes it as a text literal, hex byte literal, or binary parameter of at most 256 bytes. NULL is invalid.
The applied `default_tag` appears in the HELLO reply's `options` as bulk bytes.

## Tags in transactions

A read-write transaction has one tag for all its writes: the one of `BEGIN TAG $n`, or else the HELLO default.
A write inside it may repeat that tag. Any other explicit tag, or one in a transaction without a tag, returns INVALID_ARGUMENT, stages nothing and leaves the transaction open.
BEGIN READ ONLY takes no TAG clause and ignores the HELLO default.

## Feature

Tags need the `write_tags` feature, which new directories enable. Without it a write with a tag returns `INVALID_ARGUMENT reason=feature_disabled feature=write_tags` until an administrator runs `ENABLE FEATURE 'write_tags'`.
HELLO then reports a requested `default_tag` in `not_applied` with `reason=feature_disabled`. Reconnect after activation to apply it.
