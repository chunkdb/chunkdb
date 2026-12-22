# Feature activation decision

`chunkdb.feature.pending` belongs to directory incompatibility feature `feature_activation` (`0x10`).
The writer records decisions in checked version 2:

| Order | Bytes |
|---|---|
| 1 | `CKFA`, version `u16` = 2, reserved zero `u16` |
| 2 | directory identity, 16 bytes |
| 3 | one registered incompatibility bit `u32`, target count `u32` |
| 4 | owner scope, 40 bytes: required for `commit_groups`, otherwise all zero |
| 5 | per target: name length `u8`, name bytes, table identity, 16 bytes |
| 6 | CRC32 `u32` over every preceding byte |

Targets appear in strictly increasing name order and cover the complete table inventory.
`feature_activation` itself uses one atomic root-manifest replacement and cannot appear as the journal's activation bit.
Names follow table-name rules; identities are nonzero.
The maximum target count is 65536; the file cannot exceed 16 MiB.
The reader also accepts tag 1 for known features other than `commit_groups`. Tag 1 omits the scope field.
Malformed bounds, reserved fields, ownership, identities, inventory, or checksums prevent publication.

Recovery validates every target and syncs the journal and its parent before changing a manifest. It then unions the recorded bit into its registered owners.
Directory-only features such as migrations and `quorum_failover` do not copy their bit into table manifests.
For `shared_durability_log` the targets still cover the whole inventory. The writer prepares and syncs an empty log for each unmarked `fsync-wal` primary before recording the decision. Recovery checks or completes preparation for every unmarked participant before publishing any table manifest. An already marked table keeps its log. If activation fails with a confirmed absent decision, the writer discards the empty preparations it attempted. After an interruption, exclusive writer open on an unmarked table removes abandoned preparations once catalog recovery has handled any pending decision.
It preserves current schema, options, lineage, and other feature masks.
Every replacement and affected directory is synced before the journal is removed and its parent directory is synced.

Initial owner creation uses the bounded `chunkdb.bootstrap.pending` CKGB decision, whose complete target manifest fixes both identities before publication.
The checked empty inventory and generation-one INACTIVE owner are durable before the manifest claims them; only then is the decision removed and its directory synced.
The owner is a 512-byte CKGO root with no selected references or counter in this initial state.
Read-only startup refuses pending bootstrap, and recovery never recreates an owner lost after its manifest was committed.
A manifest or inventory temporary in a directory without a manifest or a decision refuses opening and is left in place.
The exact owner and creation envelopes are specified in [owner format](../design/COMMIT_GROUP_OWNER_FORMAT.md) and [bootstrap format](../design/COMMIT_OWNER_BOOTSTRAP.md).
An interrupted replay repeats these unions without restoring stale manifest images.
