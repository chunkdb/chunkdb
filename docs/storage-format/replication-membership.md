# Replication membership

The opt-in directory incompatibility bit `0x8000` is `quorum_failover`. The checked feature activation decision owns the bit before the server seals a genesis cut. The bit remains set when bootstrap has yet to finish.

The data-directory manifest stores the published membership as option type 3. Its value has the following fields in order.

| Field | Encoding |
|---|---|
| Version | `u8` equal to 1 for legacy membership, or 2 for membership requiring the directory log |
| Group ID | 16 bytes, nonzero |
| Genesis | 32-byte SHA-256, nonzero |
| Local member ID | Length `u8` followed by that many bytes |
| Voter count | `u8` from 1 through 64 |
| Voters | Member ID, endpoint and SCRAM user, each encoded as a `u8` length followed by that many bytes |

Voters are sorted by member ID. Member IDs, endpoint host and port pairs, and SCRAM users are unique. Endpoint comparison uses the binary form of numeric IPv4 and IPv6 addresses, or ASCII lowercase host names with a trailing dot removed. IPv4-mapped IPv6 addresses compare as IPv4. Ports compare as integers. The receiving member ID appears once in the voter list. The root manifest CRC32 covers the option. An absent option with the bit set means bootstrap is incomplete. The option requires the bit and appears at most once.

The server seals genesis by syncing the selected files and directories before writing `chunkdb.replication.pending`. This decision contains `CKRG`, a version `u16` equal to 1, a reserved zero `u16`, the 16-byte data-directory ID, a version 1 membership value, and CRC32 over the preceding bytes. Startup verifies the decision against the live directory ID and cut. It publishes and syncs the empty directory log before the manifest acquires version 2 membership. Once the replacement manifest and its parent are synced, the server removes the decision and syncs the parent again.

The genesis digest is SHA-256 over the ASCII domain `chunkdb replication genesis v1`, then the length and serialized root manifest with the group bit cleared and option 3 removed. The next field is the number of inventory entries. Each entry is its relative path length and path bytes with forward slashes, followed by the ASCII type byte `D` for directory or `F` for file. A file adds its length and full contents. All digest lengths and the entry count are little-endian `u64`. Entries are sorted by path. The inventory excludes the root manifest, the root bootstrap decision and directory log, the root `chunkdb.manifest.tmp.*`, `chunkdb.feature.pending.tmp.*`, `chunkdb.replication.pending.tmp.*` and `chunkdb.replication.log.tmp.*` files, `.chunkdb.lock` entries, and non-root `chunkdb.snapshot.live` and `chunkdb.snapshot.changes` entries. Other entries must be regular files or directories.

## Managed directory log

`chunkdb.replication.log` is one checked file, at most 64 MiB. Integers are little-endian.

| Order | Field |
|---|---|
| 1 | `CKRL` (4 bytes), version `1` (`u16`), reserved zero (`u16`) |
| 2 | Receiving data-directory ID (16 bytes) |
| 3 | SHA-256 of the version 1 encoding of the receiving member's membership (32 bytes) |
| 4 | Genesis table-manifest inventory digest (32 bytes) |
| 5 | Committed index (`u64`), applied index (`u64`, required zero in this version) |
| 6 | Entry count (`u32`, at most 65,536) |
| 7 | Entries, each with term (`u64`), index (`u64`), payload length (`u32`), then that many payload bytes |
| 8 | CRC32 of every preceding byte (`u32`) |

Genesis is term 0 and index 0. Entries start at index 1 and are contiguous. Terms are nonzero and nondecreasing. The last durable index is the entry count. The committed index cannot exceed it. Payload bytes are opaque to the storage layer. They have no wire or managed apply encoding in this stage.

The inventory digest is SHA-256 over the ASCII domain `chunkdb replication genesis tables v1` followed by the sorted table entries. Each entry has the table name length (`u8`), the name bytes, and the SHA-256 of the raw `table.manifest` bytes. It covers directories under `tables/` with valid table names. The server rejects linked tables and a missing or changed manifest.

Version 1 membership can have a missing log or an empty log from an interrupted upgrade. New bootstrap recovery can have an empty log alongside its checked genesis decision. Published version 2 membership requires a valid log, including at genesis.
