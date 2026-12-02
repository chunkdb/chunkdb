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

Voters are sorted by member ID. Member IDs, endpoint host and port pairs, and SCRAM users are unique. Endpoint comparison uses the binary form of numeric IPv4 and IPv6 addresses, or ASCII lowercase host names with a trailing dot removed. Ports compare as integers. New bootstrap files compare IPv4-mapped IPv6 addresses as IPv4. Persisted rosters retain their original endpoint spellings and digest through upgrade. A legacy roster containing an IPv4 alias can serve its checked genesis while writes, elections and log append remain fenced. The receiving member ID appears once in the voter list. The root manifest CRC32 covers the option. An absent option with the bit set means bootstrap is incomplete. The option requires the bit and appears at most once.

The server seals genesis by syncing the selected files and directories before writing `chunkdb.replication.pending`. This decision contains `CKRG`, a version `u16` equal to 1, a reserved zero `u16`, the 16-byte data-directory ID, a version 1 membership value, and CRC32 over the preceding bytes. Startup verifies the decision against the live directory ID and cut. It publishes and syncs the genesis inventory, then the empty directory log, before the manifest acquires version 2 membership. Once the replacement manifest and its parent are synced, the server removes the decision and syncs the parent again.

The genesis digest is SHA-256 over the ASCII domain `chunkdb replication genesis v1`, then the length and serialized root manifest with the group bit cleared and option 3 removed. The next field is the number of inventory entries. Each entry is its relative path length and path bytes with forward slashes, followed by the ASCII type byte `D` for directory or `F` for file. A file adds its length and full contents. All digest lengths and the entry count are little-endian `u64`. Entries are sorted by path. The inventory excludes the root manifest, the root bootstrap decision, the directory log and the genesis inventory. It also excludes root `chunkdb.manifest.tmp.*`, `chunkdb.feature.pending.tmp.*`, `chunkdb.replication.pending.tmp.*`, `chunkdb.replication.log.tmp.*` and `chunkdb.replication.inventory.tmp.*` files, `.chunkdb.lock` entries, and non-root `chunkdb.snapshot.live` and `chunkdb.snapshot.changes` entries. Other entries must be regular files or directories.

## Sealed genesis inventory

`chunkdb.replication.inventory` starts with `CKGI`, version `1` (`u16`), reserved zero (`u16`) and the 32-byte SHA-256 of the normalized root manifest used for the genesis digest. The remaining bytes are entries in the same path order as that digest. Each entry contains the path length (`u32`), the path bytes with forward slashes, the ASCII type byte `D` or `F`, the file size (`u64`) and the SHA-256 of the exact file bytes (32 bytes). Directories use zero for size and all digest bytes. The directory log binds the complete inventory file by SHA-256.

The server streams the inventory during sealing and verification. Its format limits are `2^32 − 1` bytes per pathname and `2^61 − 1` total bytes for the SHA-256 bit length. Filesystem limits apply. Startup temporarily holds the sorted path list. Serving retains only a sorted array of references, sizes and digests for live chunk files and rollback intents, plus their packed pathname bytes and per-directory transaction intent counts. Available memory limits these structures.

Startup checks the set of names, types and file sizes and the normalized manifest. It verifies the content digests of metadata and other files at open. The contents of live `tables/<name>/L_…/C_….chk` and `.wal` files are verified on chunk load. The expected WAL length, image and WAL digests, and checked rollback intents bind the bytes eligible for replay to the sealed cut.

## Managed directory log

`chunkdb.replication.log` is one checked file, at most 64 MiB. Integers are little-endian.

| Order | Field |
|---|---|
| 1 | `CKRL` (4 bytes), version `2` (`u16`), reserved zero (`u16`) |
| 2 | Receiving data-directory ID (16 bytes) |
| 3 | SHA-256 of the version 1 encoding of the receiving member's membership (32 bytes) |
| 4 | SHA-256 of `chunkdb.replication.inventory` (32 bytes) |
| 5 | Committed index (`u64`), applied index (`u64`) |
| 6 | Entry count (`u32`, at most 65,536) |
| 7 | Entries, each with term (`u64`), index (`u64`), payload length (`u32`), then that many payload bytes |
| 8 | CRC32 of every preceding byte (`u32`) |

Genesis is term 0 and index 0. Entries start at index 1 and are contiguous. Terms are nonzero and nondecreasing. The last durable index is the entry count. The applied index cannot exceed the committed index, which cannot exceed the entry count. The log stores payloads as bytes. Startup recognizes the managed catalog payload below.

Version 1 membership can have a missing log or an empty log from an interrupted upgrade. New bootstrap recovery can have an empty log alongside its checked genesis decision. Published version 2 membership requires a valid log, including at genesis. Appends require completed version 2 membership with a version 2 log, no pending bootstrap decision and distinct normalized peer endpoints.

## Managed catalog replay

The `CKMC` payload contains these fields in order. Integer fields are little-endian.

| Order | Field |
|---|---|
| 1 | `CKMC` (4 bytes), version `1` (`u16`), reserved zero (`u16`) |
| 2 | SHA-256 of the preceding `chunkdb.users` bytes (32 bytes) |
| 3 | Preceding `chunkdb.catalog` record (56 bytes) |
| 4 | Resulting `chunkdb.catalog` record (56 bytes) |
| 5 | Resulting `chunkdb.users` record (remaining payload bytes) |

The directory log CRC covers this payload. Both catalog records must be settled and share an epoch. The new revision must be higher. The users record must pass the existing format checks and retain all roster user names and at least one user manager. The preceding images bind the first entry to the sealed inventory and each subsequent entry to the preceding after-images. This payload requires `catalog_revision` and both metadata files at genesis.

`chunkdb.replication.apply` is the checked 76-byte startup apply decision. It contains `CKMA`, version `1` (`u16`), reserved zero (`u16`), receiving directory ID (16 bytes), term and index (`u64` each), SHA-256 of the committed payload (32 bytes), and CRC32 of the preceding bytes (`u32`). It may name the applied entry or the next committed entry. It is synced before either live file is replaced. The selected directory log supplies the complete after-images until the decision is retired.

Genesis excludes the root apply decision and `chunkdb.replication.apply.tmp.*` files. While checking a guarded recovery cut, the inventory verifier also skips `chunkdb.users.tmp.*` and `chunkdb.catalog.tmp.*` in the root. For the two live metadata files it checks the applied after-image digests, or the next entry's before or after digest while that entry's decision survives. All other files retain the genesis inventory checks.
