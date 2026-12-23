# Commit groups

The server commits every cross-table group and every commit with a request ID through one [synced transaction slot](../storage-format/transaction-intents.md#cross-table-decisions). It does not use the retained commit-group journal described in the second half of this note, and the journal's owner stays INACTIVE.

## What the server does

- COMMIT that writes several tables, and APPLY GROUP into several followers, take the slot. The decision is synced in every durability mode.
- A commit with a [request ID](../protocol/request-ids.md) takes the slot also when it writes one table.
- COMMIT that writes one table, [area writes and SET CHUNKS](../durability/transaction-inputs.md) commit through the table's own transaction intent.
- A conditional chunk write is a group with one member whose [WAL frame is its decision](PERSISTENCE.md#conditional-chunk-writes). It carries no group metadata.
- Other writes allocate no transaction ID and take no directory lock for the group machinery.

The slot serializes the commits that use it in their directory. While WAL archiving is on, the server refuses commits with a request ID with `INVALID_ARGUMENT reason=archive_enabled`. The writer retires each decision before it releases the table leases, so checkpoints, feeds, archives and backups only see ordinary WAL frames.

The `commit_groups` feature (incompatibility bit `0x40`) owns the slot, the GROUP and TXN WAL TLVs and the owner file. New directories and tables have it. `ENABLE FEATURE 'commit_groups'` adds it to an existing directory and all its tables in one checked decision.

## Identities

A transaction ID is a nonzero `u64` from the directory counter. The writer reserves it durably before it can appear in a reply, so a restart cannot reuse it.
Each group also has a random 16-byte identity. The GROUP TLV on a member frame is 32 bytes: the identity, the member count `u64` and the member ordinal `u64`, which is below the count.
A valid TLV does not permit replay. Recovery also needs the directory decision that names the frame.

## Order of a grouped commit

1. Lease the touched tables, then lock their chunks in table epoch and coordinate order.
2. Validate dependencies and conditions, rebase block edits, check constraints and reserve memory. A refusal here changes nothing.
3. Sync the rollback plan, append and sync every member frame, then sync the decision.
4. Replace the grouped frames with ordinary ones, publish the new states and retire the decision.

Cancellation and deadlines can refuse a commit only before its decision. An uncertain decision or a failed repair fences the participants until the writer restarts.

## Request IDs and tags

A request ID is 1 to 64 bytes and belongs to the authenticated user. A repeated request with the same content returns the retained result. A repeat with other content returns `INVALID_ARGUMENT reason=id_reused` and changes nothing.
The fingerprint hashes a fixed domain, then each statement's text and parameters with their lengths, then the effective tag. NULL differs from an empty value, and an absent tag from an empty one.
For BEGIN ID the fingerprint covers the BEGIN options and every statement of the transaction, including refused ones. COMMIT compares it before it can commit.
A duplicate that arrives while the first request runs waits for its outcome. Cancelling the waiter does not cancel the first request.
Results stay known for `--request-id-window-ms` (600000) and `--request-id-max-bytes` (67108864). See [retained request IDs](../storage-format/request-ids.md) for the file.

A tag is at most 256 bytes and travels in the [WRITE_TAG TLV](../storage-format/wal-tlvs.md). An explicit TAG on a standalone write or BEGIN overrides the HELLO default. A tag on a statement inside a transaction must equal the transaction's tag.

## Backup and restore

A backup drains table leases before it samples its cut, so the cut holds whole groups. A whole restore needs no group check.
Restoring one table reads the TXN TLVs in its WAL frames. If a frame names another table of the backup, the restore is refused with `reason=split_transactions` unless `ALLOW SPLIT` or `--allow-split` is given. A group that a checkpoint absorbed into images has no TLV left and is not reported. [Archive restore](WAL_ARCHIVE.md#commits-over-several-tables) uses the same TLVs to keep each group whole.

## The retained journal

This design keeps group decisions in a journal, so that relaxed writes and standalone stores can also form groups. No statement or option activates it. The code for its records, owner objects and recovery evidence is in the tree and has tests.

- One owner per data directory holds one journal and one counter. The [record formats](COMMIT_GROUP_FORMAT.md) and [owner formats](COMMIT_GROUP_OWNER_FORMAT.md) are pure codecs.
- An inventory binds the journal's identity, generation, certified byte cut and the digest of the certified prefix.
- A relaxed group would publish after its decision is appended, and hold its member WAL extents until a durability receipt covers them.
- Checkpoints would record which group members an image contains, and a seal would keep a decision that the journal no longer holds.
- [Group recovery](COMMIT_GROUP_RECOVERY.md) lists the evidence an active owner would need, and the [coordinator](COMMIT_GROUP_COORDINATOR.md) is the code that checks it.

### Recovery and checkpoints

The journal scanner applies these rules to a journal generation:

- Bytes at or below the certified cut are never an interrupted append. Damage there, or a shorter file, refuses recovery.
- Above the cut, an incomplete last record is an interrupted append. A failed record with a later record behind it is damage.
- After a failed final checksum or an extent past the end of the file, the record's own counts and lengths can establish a corrected extent. One to three surviving checksum bytes at the end of the file can support it.
- Without a supported boundary the scanner searches the disputed bytes for complete records. It reads at most the size of the searched suffix again.
- A valid record with a wrong identity or structure, a conflicting decision, any seal, or a receipt without an earlier matching decision refuses recovery.
