# Replication membership

The opt-in directory incompatibility bit `0x8000` is `quorum_failover`. The checked feature activation decision owns the bit before the server seals a genesis cut. The bit remains set when bootstrap has yet to finish.

The data-directory manifest stores the published membership as option type 3. Its value has the following fields in order.

| Field | Encoding |
|---|---|
| Version | `u8` equal to 1 |
| Group ID | 16 bytes, nonzero |
| Genesis | 32-byte SHA-256, nonzero |
| Local member ID | Length `u8` followed by that many bytes |
| Voter count | `u8` from 1 through 64 |
| Voters | Member ID, endpoint and SCRAM user, each encoded as a `u8` length followed by that many bytes |

Voters are sorted by member ID. Member IDs, endpoint host and port pairs, and SCRAM users are unique. Endpoint comparison uses the binary form of numeric IPv4 and IPv6 addresses, or ASCII lowercase host names with a trailing dot removed. Ports compare as integers. The receiving member ID appears once in the voter list. The root manifest CRC32 covers the option. An absent option with the bit set means bootstrap is incomplete. The option requires the bit and appears at most once.

The server seals genesis by syncing the selected files and directories before writing `chunkdb.replication.pending`. This decision contains `CKRG`, a version `u16` equal to 1, a reserved zero `u16`, the 16-byte data-directory ID, the membership value above, and CRC32 over the preceding bytes. Startup verifies the decision against the live directory ID and cut. Once the replacement manifest and its parent are synced, the server removes the decision and syncs the parent again.

The genesis digest is SHA-256 over the ASCII domain `chunkdb replication genesis v1`, then the length and serialized root manifest with the group bit cleared and option 3 removed. The next field is the number of inventory entries. Each entry is its relative path length and path bytes with forward slashes, followed by the ASCII type byte `D` for directory or `F` for file. A file adds its length and full contents. All digest lengths and the entry count are little-endian `u64`. Entries are sorted by path. The inventory excludes the root manifest, the root bootstrap decision, the root `chunkdb.manifest.tmp.*`, `chunkdb.feature.pending.tmp.*` and `chunkdb.replication.pending.tmp.*` files, `.chunkdb.lock` entries, and non-root `chunkdb.snapshot.live` and `chunkdb.snapshot.changes` entries. Other entries must be regular files or directories.
