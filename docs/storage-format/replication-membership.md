# Replication membership

The opt-in directory incompatibility bit `0x8000` is `quorum_failover`. The checked feature activation decision owns the bit before the server seals a genesis cut. The bit remains set when bootstrap has yet to finish.

The data-directory manifest stores the published membership as option type 3. Its value has the following fields in order.

| Field | Encoding |
|---|---|
| Version | `u8` with base value 1 for legacy membership, 2 for required log, 3 for log with local term and vote, or 4 for election admission. Bit `0x10` adds the learner mask |
| Group ID | 16 bytes, nonzero |
| Genesis | 32-byte SHA-256, nonzero |
| Local member ID | Length `u8` followed by that many bytes |
| Identity count | `u8` from 1 through 64 |
| Identities | Member ID, endpoint and SCRAM user, each encoded as a `u8` length followed by that many bytes |
| Initial learners (when bit `0x10` is set) | Nonzero `u64` mask, bit 0 for the first sorted identity. At least one voter must remain. |
| Current term (versions 3 and 4) | `u64` |
| Voted-for member (versions 3 and 4) | Length `u8` followed by that many member ID bytes. Zero length means no vote in the current term. |

Identities are sorted by member ID. Member IDs, endpoint host and port pairs, and SCRAM users are unique. Endpoint comparison uses the binary form of numeric IPv4 and IPv6 addresses, or ASCII lowercase host names with a trailing dot removed. Ports compare as integers. New bootstrap files compare IPv4-mapped IPv6 addresses as IPv4. Persisted rosters retain their original endpoint spellings and digest through upgrade. A legacy roster containing an IPv4 alias can serve its checked genesis while writes, elections and log append remain fenced. The receiving member ID appears once in the identity list. The root manifest CRC32 covers the option. An absent option with the bit set means bootstrap is incomplete. The option requires the bit and appears at most once.

The server seals genesis by syncing the selected files and directories before writing `chunkdb.replication.pending`. This decision contains `CKRG`, a version `u16` equal to 1, a reserved zero `u16`, the 16-byte data-directory ID, a version 1 membership value, and CRC32 over the preceding bytes. Startup verifies the decision against the live directory ID and cut. It publishes and syncs the genesis inventory, then the empty directory log, before the manifest acquires version 2 membership. Once the replacement manifest and its parent are synced, the server removes the decision and syncs the parent again.

The genesis digest is SHA-256 over the ASCII domain `chunkdb replication genesis v1`, then the length and serialized root manifest with the group bit cleared and option 3 removed. The next field is the number of inventory entries. Each entry is its relative path length and path bytes with forward slashes, followed by the ASCII type byte `D` for directory or `F` for file. A file adds its length and full contents. All digest lengths and the entry count are little-endian `u64`. Entries are sorted by path. The inventory excludes the root manifest, the root bootstrap decision, the directory log and the genesis inventory. It also excludes root `chunkdb.manifest.tmp.*`, `chunkdb.feature.pending.tmp.*`, `chunkdb.replication.pending.tmp.*`, `chunkdb.replication.log.tmp.*` and `chunkdb.replication.inventory.tmp.*` files, `.chunkdb.lock` entries, and non-root `chunkdb.snapshot.live` and `chunkdb.snapshot.changes` entries. Other entries must be regular files or directories.

## Local term and vote

Version 3 records the current term and vote in the same checked root manifest as the local member and its roster. Term zero requires an empty vote. A nonempty vote must name an identity in the stored roster and requires distinct roster endpoints. The record cannot coexist with a pending bootstrap decision. A reader that supports only membership versions 1 and 2 refuses version 3.

Startup upgrades the option after membership admission, local replay and any configured startup catch-up. An empty vote adds nine bytes. If the replacement would exceed the checked manifest's 64 KiB limit, startup retains version 2 and preserves all options. The upgrade initializes the term to the last durable directory-log term, or zero at genesis. A pre-election import that leaves a higher durable log term raises the local term and leaves the vote empty in that higher term. Restart otherwise preserves the recorded term and vote. The roster digest, bootstrap decision, directory-log membership digest and normalized genesis manifest exclude the term and vote.

Version 4 preserves the version 3 layout. It records that the member has entered elections, even with an empty vote and no entries from that term. Earlier readers refuse this version. The normalized bootstrap encoding always uses base version 1 for identity checks. The optional learner bit and mask are part of this encoding in every version. The term, vote and participation flag are excluded from the identity digest.

## Sealed genesis inventory

`chunkdb.replication.inventory` starts with `CKGI`, version `1` (`u16`), reserved zero (`u16`) and the 32-byte SHA-256 of the normalized root manifest used for the genesis digest. The remaining bytes are entries in the same path order as that digest. Each entry contains the path length (`u32`), the path bytes with forward slashes, the ASCII type byte `D` or `F`, the file size (`u64`) and the SHA-256 of the exact file bytes (32 bytes). Directories use zero for size and all digest bytes. The directory log binds the complete inventory file by SHA-256.

Version `2` adds one nonzero `u64` after the manifest digest. This version floor is above every version token of the tables that gave up a name after genesis. A table that later takes such a name opens its version clock at or above the floor. A table installation writes version 2 once its cut has a floor. Binaries that know only version 1 refuse it.

The server streams the inventory during sealing and verification. Its format limits are `2^32 − 1` bytes per pathname and `2^61 − 1` total bytes for the SHA-256 bit length. Filesystem limits apply. Startup temporarily holds the sorted path list. Serving retains only a sorted array of references, sizes and digests for live chunk files and rollback intents, plus their packed pathname bytes and per-directory transaction intent counts. Available memory limits these structures.

Startup checks the set of names, types and file sizes and the normalized manifest. It verifies the content digests of metadata and other files at open. The contents of live `tables/<name>/L_…/C_….chk` and `.wal` files are verified on chunk load. The WAL reader checks the sealed length on the open handle before allocating and verifies the bytes from that handle before replay. Image and rollback intent digests bind those inputs to the same cut. Startup checks the names, types and extents of files directly under each table’s `.chunkdb.feed` directory. Managed feed service is fenced. The offline verifier checks the archive file digests.

## Managed directory log

`chunkdb.replication.log` is one checked file, at most 64 MiB. Integers are little-endian. A member with synchronous writes uses a [segmented log](replication-log.md) instead.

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

Version 1 membership can have a missing log or an empty log from an interrupted upgrade. New bootstrap recovery can have an empty log alongside its checked genesis decision. Published membership versions 2 through 5 require a valid log, including at genesis. Appends require membership version 2 or later, a valid log, a retired bootstrap decision and distinct normalized peer endpoints.

### Compacted catalog snapshot base

Version 3 of `CKRL` uses the version 2 common header with version set to 3 and the reserved `u64` after the committed index replaced by the nonzero snapshot base index. The count covers only retained entries. These fields follow the count, before the retained entries and final CRC32.

| Order | Field |
|---|---|
| 1 | Snapshot base term (nonzero `u64`) |
| 2 | Applied-prefix SHA-256 immediately before the base entry (32 bytes) |
| 3 | SHA-256 of the genesis users file (32 bytes) |
| 4 | Genesis catalog file present (`u8`, 0 or 1), then its SHA-256 (32 bytes, all zero when absent) |
| 5 | Base payload length (`u32`), then the complete applied `CKMC`, `CKMT` or `CKME` payload at the base |

A `CKMC` or `CKMT` base retains the catalog revision and users after-images, even after later entries replace the live copies. A `CKME` base binds the unchanged live files by digest and stores the complete voter configuration. The log binds the receiving directory, local membership and inventory. A guarded table installation replaces the table records in the inventory with those of the applied cut. All other inventory records retain their genesis values.

Retained entries start at the base index plus one. The base term and retained terms are nondecreasing. The last durable index is the base index plus the retained count, with at most 65,536 retained entries. The committed index falls between the base and last durable indexes. The 64 MiB file limit includes the base. A table change counts only with its reference, not with the table contents. An append can match the base by term and index, and previous positions below the base return no match.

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

`chunkdb.replication.applied` is the 140-byte applied-position record. Its fields are `CKMP`, version `1` (`u16`), reserved zero (`u16`), receiving directory ID (16 bytes), SHA-256 of the version 1 membership encoding (32 bytes), SHA-256 of `chunkdb.replication.inventory` (32 bytes), applied term and index (`u64` each), the applied-prefix SHA-256 (32 bytes), and CRC32 of the preceding bytes (`u32`). Absence represents term 0 and index 0. A stored position must match the committed prefix. The prefix digest starts at 32 zero bytes. For each entry through the applied index, hash the ASCII domain `chunkdb replication applied prefix v1`, the preceding prefix digest, and the entry's term, index, payload length and payload in directory log encoding. The result becomes the new prefix digest.

Genesis excludes the root apply decision, applied position and install guard and their atomic temporaries. It also excludes `chunkdb.replication.apply.users.tmp.*` and `chunkdb.replication.apply.catalog.tmp.*` in the root. Standalone users and catalog temporary files already in the genesis cut remain covered by its inventory. Replay checks live metadata against the applied after-image digests, or the next entry's preceding and resulting states while that entry's decision survives. Table files are checked against the inventory, which a table installation replaces. All other files retain the genesis inventory checks.

## Election catalog records

A participating member stores election records in the same checked directory log. Each `CKME` payload is 96 bytes. Integers are little-endian.

| Offset | Field |
|---|---|
| 0 | `CKME`, version 1 (`u16`), kind (`u16`) |
| 8 | Voters, incoming voters and retired identities (three `u64` masks in bootstrap order) |
| 32 | SHA-256 of the settled users file |
| 64 | SHA-256 of the settled catalog revision file |

Kind 1 begins a higher term and preserves the latest configuration. Kind 2 changes exactly one voter and introduces a nonempty incoming set. Kind 3 replaces the voters with that set, clears the incoming set and retires removed identities. Retired identities cannot rejoin. A term start during a joint change preserves both sets.

These entries leave both metadata files unchanged. The committed log and checked applied position publish the configuration without a file-move guard. Recovery checks the masks, transition sequence, metadata digests and applied-prefix proof, and completes any committed but unapplied entries. A compacted base keeps all three masks. Legacy catalog after-images cannot follow an election record.

## Guarded directory installation

A `CKMT` table entry names a complete table tree without its contents. It starts with `CKMT`, version 2 and reserved zero (`u16` each). Sections follow in ascending tag order. Each section has a tag and reserved zero (`u16` each), a content length (`u32`) and that many bytes. A member refuses an unknown tag, because a skipped section could change what replay must do. A binary that only understands `CKMC` refuses a committed `CKMT` entry. No released binary wrote version 1, which held the contents, and it is refused.

| Tag | Section | Content |
|---|---|---|
| 1 | Tree, required | Digest of the preceding tree (32 bytes), digest of the resulting tree (32 bytes), length of its records, total length of its files, and version floor (`u64` each) |
| 2 | Names, absent when no name changes | One or more changes. Each has the old name and epoch, then the new name and epoch. A name is a `u8` length and its bytes, and an epoch is 16 bytes. An absent side has a zero length and a zero epoch |
| 3 | Catalog, required | A complete `CKMC` payload |

A change without an old side creates a table, and one without a new side drops it. Equal epochs rename a table. Equal names replace the table with another epoch. All changes of an entry take effect together, so two renames can exchange names. The result must equal the names and epochs in the resulting tree.

The records of a tree are the inventory entries below `tables/`, in the same order and encoding. The tree digest is SHA-256 over the ASCII domain `chunkdb replication tables v1` followed by those records. A member therefore names its live tables from its own inventory. The tree must hold native WAL tables, so a shared durability log or a pending native WAL conversion is refused. Locks and live snapshot coordination files stay local. Before publication the member checks table names, epochs, ownership, manifests, clocks and chunk files. A table that keeps its epoch must also keep its lineage and cannot regress. The version floor must cover the clock of every local table that gives up its name.

A staged tree lives in `.chunkdb.lock/replication.trees/<name>/`, where the name is the first 16 bytes of the tree digest in lowercase hex. The directory holds the encoded `records` and the files under `tables/`. A transfer fills `incoming/` with the same layout and renames it after syncing the complete tree. The next attempt continues from the end of a file in `incoming/` that is shorter than its record. If the finished file does not match its digest, those bytes belonged to an earlier tree, and the file is fetched again from its start. Keep `.chunkdb.lock` with a stopped member that has unapplied entries or a pending install.

The peer snapshot starts with `CKRS`, version 2 and reserved zero (`u16` each), group ID (16 bytes), genesis digest (32 bytes), roster digest (64 lowercase hexadecimal bytes), included term and index (`u64` each) and preceding prefix (32 bytes). A `u32` length and the included entry payload follow. Then come the tree digest, record length, content length and version floor as in tag 1. A `u32` table count and that many names with epochs describe the namespace. If the included entry is a `CKME` record, a `u32` length with the users file and the 56-byte catalog record end the snapshot, because that record holds only their digests. Version 3 is the snapshot of a directory with synchronous writes. The prefix is then the digest through the included position, and the payload is a `CKME` record that states the voter configuration there. After the catalog record follow the last transaction ID (`u64`), a `u32` count and that many [retained request results](request-ids.md), each with a `u32` length. [Peer transfer](../protocol/replication-group.md#fetch-a-snapshot) supplies the SHA-256 over the whole record. The tree itself is transferred [in pieces](../protocol/replication-group.md#fetch-a-table-tree).

`chunkdb.replication.install` contains `CKRI`, version 3 for a directory installation and reserved zero (`u16` each), SHA-256 of the local directory manifest, previous and target applied positions (term then index, each `u64`), six pairs of SHA-256 digests and a final CRC32. Each pair identifies the previous and next state of one component, in order of publication: the table tree by its digest, then the bytes of users, catalog revision, inventory, directory log and applied position. A zero digest represents an absent previous catalog or applied position. The next table tree stays in `replication.trees/` until its rename. The other staged successors and the parked previous tables live under `.chunkdb.lock/replication.stage/` until durable retirement of the guard.

At every step one path holds the previous tables and another holds the next ones, so recovery finds its place from the paths. It compares each tree with the inventory that describes it. The inventory moves after the tables, so the live inventory describes the previous tree until then.

Version 2 of the guard is a log installation. It carries only the last two pairs, for the directory log and the applied position, and has the same other fields. An elected leader's `CKME` base uses it when the member already has the catalog that the record names, because the tables, users, catalog revision and inventory stay in place.

Version 4 is a directory installation of a member with synchronous writes. The SHA-256 of `replication.stage/commits` follows the six pairs. That file has the last transaction ID and the retained results as in the snapshot, and recovery publishes them again until the guard is gone. The previous table digest only repeats the live inventory, because the tables have changed since. The new log segment stands under `replication.stage/chunkdb.replication.segments/` and moves right before the header that names it.
