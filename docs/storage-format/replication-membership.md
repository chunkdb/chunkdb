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

Startup checks the set of names, types and file sizes and the normalized manifest. It verifies the content digests of metadata and other files at open. The contents of live `tables/<name>/L_…/C_….chk` and `.wal` files are verified on chunk load. The WAL reader checks the sealed length on the open handle before allocating and verifies the bytes from that handle before replay. Image and rollback intent digests bind those inputs to the same cut. Startup checks the names, types and extents of files directly under each table’s `.chunkdb.feed` directory. Managed feed service is fenced. The offline verifier checks the archive file digests.

## Managed directory log

`chunkdb.replication.log` is one checked file, at most 64 MiB. Integers are little-endian.

| Order | Field |
|---|---|
| 1 | `CKRL` (4 bytes), version `2` (`u16`), reserved zero (`u16`) |
| 2 | Receiving data-directory ID (16 bytes) |
| 3 | SHA-256 of the version 1 encoding of the receiving member's membership (32 bytes) |
| 4 | SHA-256 of `chunkdb.replication.inventory` (32 bytes) |
| 5 | Committed index (`u64`), reserved zero (`u64`) |
| 6 | Entry count (`u32`, at most 65,536) |
| 7 | Entries, each with term (`u64`), index (`u64`), payload length (`u32`), then that many payload bytes |
| 8 | CRC32 of every preceding byte (`u32`) |

Genesis is term 0 and index 0. Entries start at index 1 and are contiguous. Terms are nonzero and nondecreasing. The last durable index is the entry count. The committed index cannot exceed the entry count. Startup recognizes the managed catalog and table payloads below.

Version 1 membership can have a missing log or an empty log from an interrupted upgrade. New bootstrap recovery can have an empty log alongside its checked genesis decision. Published version 2 membership requires a valid log, including at genesis. Appends require completed version 2 membership, a valid log, no pending bootstrap decision and distinct normalized peer endpoints.

### Compacted catalog snapshot base

Version 3 of `CKRL` uses the version 2 common header with version set to 3 and the reserved `u64` after the committed index replaced by the nonzero snapshot base index. The count covers only retained entries. These fields follow the count, before the retained entries and final CRC32.

| Order | Field |
|---|---|
| 1 | Snapshot base term (nonzero `u64`) |
| 2 | Applied-prefix SHA-256 immediately before the base entry (32 bytes) |
| 3 | SHA-256 of the genesis users file (32 bytes) |
| 4 | Genesis catalog file present (`u8`, 0 or 1), then its SHA-256 (32 bytes, all zero when absent) |
| 5 | Base payload length (`u32`), then the complete applied `CKMC` or `CKMT` payload at the base |

The base retains the catalog revision and users after-images. The log binds the receiving directory, local membership and inventory. A guarded table installation replaces the table records in the inventory with those of the applied cut. All other inventory records retain their genesis values.

Retained entries start at the base index plus one. The base term and retained terms are nondecreasing. The last durable index is the base index plus the retained count, with at most 65,536 retained entries. The committed index falls between the base and last durable indexes. The 64 MiB file limit includes the base. An append can match the base by term and index, and previous positions below the base return no match.

A compacted log requires the version 1 applied-position record at or beyond the base. To verify its proof, extend the stored preceding-prefix digest using the base term, index and payload, then extend it through the retained entries up to the applied index. At base index 1 the preceding digest is all zero. The first retained committed entry must name the base after-images as its predecessors. An apply decision must name a retained entry above the base. If a matching append would exceed the bounds, the same replacement can advance the base through the verified applied index and publish the append.

New members start with log version 2. Previous binaries that only recognize version 2 refuse version 3 logs.

An authenticated [peer fetch](../protocol/replication-group.md#fetch-committed-log-entries) serves individual fields and payload fragments from the confirmed committed range. A matched preceding position also returns its applied-prefix digest, computed from the base and retained entries. The local log header, inventory and applied-position record stay local. The base position is available as a match boundary. Requests below it receive the snapshot-required state.

Catch-up checks the received prefix and after-images before appending a committed suffix. The local membership and inventory bindings continue to identify the receiver's own directory.

## Managed catalog replay

The `CKMC` payload contains these fields in order. Integer fields are little-endian.

| Order | Field |
|---|---|
| 1 | `CKMC` (4 bytes), version `1` (`u16`), reserved zero (`u16`) |
| 2 | SHA-256 of the preceding `chunkdb.users` bytes (32 bytes) |
| 3 | Preceding `chunkdb.catalog` record (56 bytes) |
| 4 | Resulting `chunkdb.catalog` record (56 bytes) |
| 5 | Resulting `chunkdb.users` record (remaining payload bytes) |

The directory log CRC covers this payload. The resulting catalog record is settled. Catalog entries advance the revision within one epoch. Entry 1 may name an older sealed in-progress baseline and settle it at a higher revision. Entry 1 may also replace a sealed baseline at the maximum revision with a different epoch and a positive revision. If the sealed cut has no catalog record, the preceding catalog field at entry 1 contains 56 zero bytes and the resulting record starts an epoch at a positive revision. The users record must pass its format checks and retain all roster user names and at least one user manager. The preceding images bind the first entry to the sealed inventory and each subsequent entry to the preceding after-images. This payload requires the `catalog_revision` feature and a sealed users record. New seeds also require a settled catalog record with revision space remaining.

`chunkdb.replication.apply` is the checked 76-byte startup apply decision. It contains `CKMA`, version `1` (`u16`), reserved zero (`u16`), receiving directory ID (16 bytes), term and index (`u64` each), SHA-256 of the committed payload (32 bytes), and CRC32 of the preceding bytes (`u32`). It may name the applied entry or the next committed entry. It is synced before either live file is replaced. The selected directory log supplies the complete after-images until the decision is retired.

`chunkdb.replication.applied` is the 140-byte applied-position record. Its fields are `CKMP`, version `1` (`u16`), reserved zero (`u16`), receiving directory ID (16 bytes), SHA-256 of the version 1 membership encoding (32 bytes), SHA-256 of the genesis inventory (32 bytes), applied term and index (`u64` each), the applied-prefix SHA-256 (32 bytes), and CRC32 of the preceding bytes (`u32`). Absence represents term 0 and index 0. A stored position must match the committed prefix. The prefix digest starts at 32 zero bytes. For each entry through the applied index, hash the ASCII domain `chunkdb replication applied prefix v1`, the preceding prefix digest, and the entry's term, index, payload length and payload in directory log encoding. The result becomes the new prefix digest.

Genesis excludes the root apply decision, applied position and install guard and their atomic temporaries. It also excludes `chunkdb.replication.apply.users.tmp.*` and `chunkdb.replication.apply.catalog.tmp.*` in the root. Standalone users and catalog temporary files already in the genesis cut remain covered by its inventory. Replay checks live metadata against the applied after-image digests, or the next entry's preceding and resulting states while that entry's decision survives.

## Guarded directory installation

A `CKMT` table entry contains version 1 and reserved zero (`u16` each), the SHA-256 of the preceding encoded table tree, the byte length of the resulting tree (`u32`), that tree and a complete `CKMC` payload. The directory log limit includes all those bytes. A binary that only understands `CKMC` refuses a committed `CKMT` entry.

The tree contains at most 64 MiB of records sorted by relative path under `tables/`. Each record holds path length (`u32`), path bytes with forward slashes, type `D` or `F`, content length (`u32`), SHA-256 of the content and the content bytes. A directory has empty content. Locks and live snapshot coordination files stay local. The tree must hold native WAL tables, so a shared durability log or a pending native WAL conversion is refused. Installation checks the table names, epochs, lineage, ownership, manifests, clocks and chunk files before publication.

The peer snapshot starts with `CKRS`, version 1 and reserved zero (`u16` each), group ID (16 bytes), genesis digest (32 bytes), roster digest (64 lowercase hexadecimal bytes), included term and index (`u64` each) and preceding prefix (32 bytes). Two `u32` length-prefixed values follow, the included entry payload and the table tree. [Peer transfer](../protocol/replication-group.md#fetch-a-snapshot) supplies the SHA-256 over the whole record.

`chunkdb.replication.install` contains `CKRI`, version 1 and reserved zero (`u16` each), SHA-256 of the local directory manifest, previous and target applied positions (term then index, each `u64`), six pairs of SHA-256 digests and a final CRC32. Each pair identifies the previous and next bytes of one component, in order of publication. They cover the encoded table tree, users, catalog revision, inventory, directory log and applied position. A zero digest represents an absent previous catalog or applied position. The staged successors and parked predecessor live under `.chunkdb.lock/replication.stage/` until durable retirement of the guard.
