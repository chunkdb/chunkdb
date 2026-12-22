# WAL metadata TLVs

TLVs fill their declared area exactly; each known type appears at most once:

<!-- Next free WAL TLV type is 8 (7 for TXN). -->

| Type | TLV body |
|---|---|
| 1 TAG | nonempty opaque bytes |
| 2 SCHEMA | schema version `u64`; absent means version 1 |
| 3 USER | nonempty writer-identity bytes, requiring the feed-slots feature; absent for anonymous writes |
| 4 GROUP | reserved for commit groups: nonzero 16-byte group identity, `u64` member count, `u64` member ordinal. Serving replay refuses GROUP frames, including in a table with `commit_groups`. |
| 5 MESSAGE | channel length `u8` (1–63), the channel (`[a-z_][a-z0-9_.]*`), then 0–16384 message bytes, requiring the `messages` feature; never in a collection frame |
| 6 WRITE_TAG | 0–256 opaque bytes, requiring the `write_tags` feature in the table manifest; forbidden in a collection frame |
| 7 TXN | transaction ID `u64` (nonzero), table count `u16` (1–512), then per table its 16-byte epoch, name length `u8` and name, requiring the `commit_groups` feature; forbidden in a collection frame |

All TLVs including their four-byte headers must fit the 65535-byte area; TAG's usable size therefore depends on other metadata in the frame.
GROUP is exactly 32 bytes, its count is positive and its ordinal is below that count.
A commit's MESSAGE is on one frame only: a single-chunk write's frame, or a transaction's first frame in coordinate order; see [Messages](../design/MESSAGES.md).
An unchanged write that publishes a message still logs a record, its unchanged presence or state, which replay applies without effect.
Replay validates MESSAGE with the frame and does not apply it to chunk state.
WRITE_TAG carries the client tag for the whole commit, separate from type 1 TAG. A present zero-length WRITE_TAG is an empty tag. Untagged commits omit the field and their frame encoding stays the same.
A tagged commit includes it on exactly one frame, the standalone write's frame or the transaction's first frame in coordinate order.
A WAL created before feature activation keeps its file header and can carry WRITE_TAG once the table manifest enables it.
Replay checks the TLV with the frame and leaves chunk state alone. Live feed and slot replay obtain the tag from the frame.
TXN identifies a cross-table commit, with or without a [request ID](request-ids.md): the directory transaction ID and every table the commit changed, by the name it had, in ascending name order with distinct nonzero epochs.
It is on the first frame of each changed table in coordinate order and stays in the native frame after the GROUP TLV is removed, so slot replay after a restart delivers the same identity as the live feed.
A commit that writes one table has no TXN, also when its request ID takes it through the directory slot, so split detection never counts it. A follower stores the source's TXN unchanged. A restore or promotion that gives a table a new epoch rewrites its frames without TXN, because the listed epochs belong to the earlier directory.
`commit_groups` owns the TLV together with GROUP. A build that knows the feature without TXN refuses such a frame as damage and leaves the WAL in place.
