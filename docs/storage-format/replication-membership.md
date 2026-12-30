# Replication membership

The opt-in directory incompatibility bit `0x8000` is `quorum_failover`. The checked feature activation decision owns the bit before the server seals a genesis cut. The bit remains set when bootstrap has yet to finish.

The data-directory manifest stores who this member is as option type 3. The other members are in the [election records](#election-catalog-records) of its log. The value has the following fields in order. Integers are little-endian, and a text is a length (`u8`) and that many bytes.

| Field | Encoding |
|---|---|
| Version | `u8`, 6. Earlier versions were never released, and no reader accepts them. Create such a group again |
| Group ID | 16 bytes, nonzero |
| Genesis | 32-byte SHA-256, nonzero |
| Identity | 16 bytes, nonzero. It names this directory for good |
| Member ID, endpoint | Two texts |
| Origin | `u8`: 1 for a founder, 2 for a member that joined a running group |
| Term | `u64` |
| Vote | Identity that got the vote in that term, or 16 zero bytes. Term 0 has no vote |
| Sections | Length of all sections (`u16`), then each section with its type (`u16`), flags (`u16`), length (`u32`) and bytes, in ascending type |

Flag bit 0 marks a section that a reader must understand. A member keeps an unknown section without the flag in every rewrite. Without sections the directory has elections and [synchronous writes](../reference/server/replication-group.md#take-writes-with-a-quorum).

Section 1 is required and belongs to a directory that a bootstrap file made. It has the mode (`u8`: bit 0 for elections, bit 1 for synchronous writes), a member count (`u8`, 1 to 64), and the [member records](#member-record) in ascending member ID. The record of the receiving member has the identity, ID and endpoint of the option itself. At least one member has a vote. A bootstrap file names no identities, so every member derives the same ones: the first 16 bytes of SHA-256 over the ASCII domain `chunkdb bootstrap member v1`, the group ID and the member ID.

Section 2 is required and belongs to a joined member. It has the admitted index (`u64`, at least 2), which is the index of the log entry that added the member, and the endpoint of the leader that admitted it (text). The member shows the index to the others until its own log names it. It asks at the endpoint for its place while no member connects to it. A founder has no such section.

The root manifest CRC32 covers the option. An absent option with the bit set means bootstrap is incomplete. The option requires the bit and appears at most once. Bootstrap publishes it after it seals the [genesis cut](replication-genesis.md).

The members at log index 0 are those of section 1. Without it a founder is the only voter, and a joined member knows no member before its first directory. Until then its log is empty, it has no users file, and it stores no entry.

The member digest binds the log files to this directory. It is SHA-256 over the ASCII domain `chunkdb replication member v1`, the group ID, the genesis and the identity.

## Local term and vote

The manifest records the current term and vote. Both change together in one checked replacement, and their fields always have the same size, so a vote also fits into a full manifest. The record cannot have a term while a bootstrap decision is pending.

The term never decreases, and a vote never changes within its term. Startup compares the term with the last durable entry of the log. Without elections nothing else records the term of a received entry, so startup raises the local term to it and leaves the vote empty. With elections a log ahead of the term is damage. The mode bits are set once and stay.

## Member record

One record describes one member. The same bytes are in the manifest, in election records and in the greeting of a [peer session](../protocol/replication-group.md#peer-sessions).

| Order | Field |
|---|---|
| 1 | Length of the rest of the record (`u16`) |
| 2 | Identity (16 bytes), nonzero |
| 3 | State (`u8`): bit 0 voter, bit 1 incoming voter, bit 2 wants a vote. Then a reserved zero (`u8`) |
| 4 | Admitted index (`u64`): index of the log entry that added the member, 1 for a founder, 0 only in a request to join |
| 5 | Identity of the voter whose vote this member takes (16 bytes), or zero |
| 6 | Member ID, then endpoint (texts) |
| 7 | Extensions to the end of the record, in ascending type: type (`u16`), flags (`u16`), length (`u16`) and bytes |

A member without a vote is a learner. A voter does not ask for a vote. A reader refuses an unknown extension whose flag bit 0 is set. It keeps any other one and writes it again in later records.

Identities, member IDs and endpoints are unique in a group. Only a member and the voter that it replaces share the ID, and they can share the endpoint. Endpoint comparison uses the binary form of numeric IPv4 and IPv6 addresses, or ASCII lowercase host names with a trailing dot removed. An IPv4-mapped IPv6 address counts as the IPv4 one. Ports compare as integers. A group has at most 64 members at one time.

## Managed directory log

`chunkdb.replication.log` is one checked file, at most 64 MiB. Integers are little-endian. A member with synchronous writes uses a [segmented log](replication-log.md) instead.

| Order | Field |
|---|---|
| 1 | `CKRL` (4 bytes), version `2` (`u16`), reserved zero (`u16`) |
| 2 | Receiving data-directory ID (16 bytes) |
| 3 | Member digest of the receiving member (32 bytes) |
| 4 | SHA-256 of `chunkdb.replication.inventory` (32 bytes) |
| 5 | Committed index (`u64`), reserved zero (`u64`) |
| 6 | Entry count (`u32`, at most 65,536) |
| 7 | Entries, each with term (`u64`), index (`u64`), payload length (`u32`), then that many payload bytes |
| 8 | CRC32 of every preceding byte (`u32`) |

Genesis is term 0 and index 0. Entries start at index 1 and are contiguous. Terms are nonzero and nondecreasing. The last durable index is the entry count. The committed index cannot exceed the entry count. Startup recognizes the managed catalog and table payloads below.

An interrupted bootstrap can have a missing or empty log alongside its checked genesis decision. A published membership requires a valid log, including at genesis. Appends also require a retired bootstrap decision.

### Compacted catalog snapshot base

Version 3 of `CKRL` uses the version 2 common header with version set to 3 and the reserved `u64` after the committed index replaced by the nonzero snapshot base index. The count covers only retained entries. These fields follow the count, before the retained entries and final CRC32.

| Order | Field |
|---|---|
| 1 | Snapshot base term (nonzero `u64`) |
| 2 | Applied-prefix SHA-256 immediately before the base entry (32 bytes) |
| 3 | SHA-256 of the genesis users file (32 bytes) |
| 4 | Genesis catalog file present (`u8`, 0 or 1), then its SHA-256 (32 bytes, all zero when absent) |
| 5 | Base payload length (`u32`), then the complete applied `CKMC`, `CKMT` or `CKME` payload at the base |

A `CKMC` or `CKMT` base retains the catalog revision and users after-images, even after later entries replace the live copies. A `CKME` base binds the unchanged live files by digest and names all members. The log binds the receiving directory, local membership and inventory. A guarded table installation replaces the table records in the inventory with those of the applied cut. All other inventory records retain their genesis values.

Retained entries start at the base index plus one. The base term and retained terms are nondecreasing. The last durable index is the base index plus the retained count, with at most 65,536 retained entries. The committed index falls between the base and last durable indexes. The 64 MiB file limit includes the base. A table change counts only with its reference, not with the table contents. An append can match the base by term and index, and previous positions below the base return no match.

A compacted log requires the version 1 applied-position record at or beyond the base. To verify its proof, extend the stored preceding-prefix digest using the base term, index and payload, then extend it through the retained entries up to the applied index. At base index 1 the preceding digest is all zero. The first retained committed entry must name the base after-images as its predecessors. An apply decision must name a retained entry above the base. If a matching append would exceed the bounds, the same replacement can advance the base through the verified applied index and publish the append.

New members start with log version 2. After replay, startup compacts the applied entries into the base when there are at least 64 of them or when the base and entries it would drop reach 32 MiB.

## Managed catalog replay

The `CKMC` payload contains these fields in order. Integer fields are little-endian.

| Order | Field |
|---|---|
| 1 | `CKMC` (4 bytes), version `1` (`u16`), reserved zero (`u16`) |
| 2 | SHA-256 of the preceding `chunkdb.users` bytes (32 bytes) |
| 3 | Preceding `chunkdb.catalog` record (56 bytes) |
| 4 | Resulting `chunkdb.catalog` record (56 bytes) |
| 5 | Resulting `chunkdb.users` record (remaining payload bytes) |

The directory log CRC covers this payload. The resulting catalog record is settled. Catalog entries advance the revision within one epoch. Entry 1 may name an older sealed in-progress baseline and settle it at a higher revision. Entry 1 may also replace a sealed baseline at the maximum revision with a different epoch and a positive revision. If the sealed cut has no catalog record, the preceding catalog field at entry 1 contains 56 zero bytes and the resulting record starts an epoch at a positive revision. The users record must pass its format checks and retain at least one user manager. The preceding images bind the first entry to the sealed inventory and each subsequent entry to the preceding after-images. This payload requires the `catalog_revision` feature and a sealed users record. New seeds also require a settled catalog record with revision space remaining.

`chunkdb.replication.apply` is the checked 76-byte startup apply decision. It contains `CKMA`, version `1` (`u16`), reserved zero (`u16`), receiving directory ID (16 bytes), term and index (`u64` each), SHA-256 of the committed payload (32 bytes), and CRC32 of the preceding bytes (`u32`). It may name the applied entry or the next committed entry. It is synced before either live file is replaced. The selected directory log supplies the complete after-images until the decision is retired.

A member with synchronous writes uses the same file and bytes as the marker of its last [compaction](replication-log.md#maintenance-entries) or [definition entry](replication-log.md#definition-entries). It is replaced and synced before the first effect of that entry, after the earlier writes of the entry's tables are durable, except those of a table that it drops. The marker is never retired, and a directory installation leaves it in place. It means that the entry is committed, that every such entry before it is finished, and that every later one has not begun. A marker at or below the applied position has no effect. Above it, the directory log must hold the entry with the same term and payload digest, or the member does not start. The next start then [finishes this entry](../design/SYNCHRONOUS_WRITES.md#the-change-marker).

`chunkdb.replication.applied` is the 140-byte applied-position record. Its fields are `CKMP`, version `1` (`u16`), reserved zero (`u16`), receiving directory ID (16 bytes), member digest (32 bytes), SHA-256 of `chunkdb.replication.inventory` (32 bytes), applied term and index (`u64` each), the applied-prefix SHA-256 (32 bytes), and CRC32 of the preceding bytes (`u32`). Absence represents term 0 and index 0. A stored position must match the committed prefix. The prefix digest starts at 32 zero bytes. For each entry through the applied index, hash the ASCII domain `chunkdb replication applied prefix v1`, the preceding prefix digest, and the entry's term, index, payload length and payload in directory log encoding. The result becomes the new prefix digest.

Replay checks live metadata against the applied after-image digests, or the next entry's preceding and resulting states while that entry's decision survives. Table files are checked against the inventory, which a table installation replaces. All other files retain the genesis inventory checks.

## Election catalog records

A participating member stores election records in the same checked directory log. Each one lists all members, so the newest record in a log says who belongs to the group. A record begins with `CKME`, version `2` (`u16`) and its kind (`u16`), and has at most 64 KiB. Version 1 was never released, and no reader accepts it. Sections follow, each with a type (`u16`), flags (`u16`), a length (`u32`) and its bytes. Flag bit 0 marks a section that a reader must understand.

| Type | Contents, both required |
|---|---|
| 1, digests | SHA-256 of the users file and of the catalog revision file (32 bytes each) |
| 2, members | Configuration index (`u64`), member count (`u16`), then the [member records](#member-record) in ascending identity |

| Kind | Meaning |
|---|---|
| 1, term start | Begins a higher term and repeats the members, also during a joint change |
| 2, joint | Marks the complete next set of voters as incoming, old voters that stay included. Nothing else changes |
| 3, final | Follows a committed joint record. The incoming members are the voters, and every other old voter leaves the list. Learners stay |
| 4, learners | Adds or removes learners, or changes what they wait for. Voters stay as they are |

The digest of the users file is that after every entry before the record, whether the member that writes or stores the record has applied them or not. An [entry that changes users](replication-log.md#definition-entries) names the digest before and after it, so the digests of a log form one chain. The catalog revision file never changes on a member with synchronous writes.

The configuration index is the index of the entry that last changed the members, and 1 for the founders. In kinds 2, 3 and 4 it is the index of the record itself, in a term start the earlier value. It stays the same when that entry leaves the log. During a joint change every decision needs a majority of the voters and another one of the incoming voters. Only one change is in flight at a time.

There is no list of removed members. A member that the latest and the committed configuration both lack is removed if the committed log reaches its admitted index. Its identity never returns, because a member that lost its votes could vote twice in one term. Only a server that had not heard of its admission can ask again with the same identity. It has voted in no term, and a new record gives it a new admitted index.

Election records leave both metadata files unchanged. The committed log and checked applied position publish the members without a file-move guard. Recovery checks each record, the step from the preceding one, the metadata digests and the applied-prefix proof, and completes any committed but unapplied entries. A compacted base names all members at its position. `CKMC` and `CKMT` entries cannot follow an election record.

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

The peer snapshot starts with `CKRS`, version 2 and reserved zero (`u16` each), group ID (16 bytes), genesis digest (32 bytes), included term and index (`u64` each) and preceding prefix (32 bytes). A `u32` length and the included entry payload follow. Then come the tree digest, record length, content length and version floor as in tag 1. A `u32` table count and that many names with epochs describe the namespace. If the included entry is a `CKME` record, a `u32` length with the users file and the 56-byte catalog record end the snapshot, because that record holds only their digests. Version 4 is the snapshot of a directory with synchronous writes, and version 3 is not read. The prefix is then the digest through the included position, and the payload is a `CKME` record that states the members there. After the catalog record follow the last transaction ID (`u64`), a `u32` count and that many [retained request results](request-ids.md), each with a `u32` length. Sections follow to the end, each with a type (`u16`), flags (`u16`), a length (`u32`) and its bytes, in ascending type. Flag bit 0 marks a section that a reader must understand. Section 1 has the bytes of the [migration ledger](named-migrations.md), or none without one. Section 2 has the incompatible [feature bits](feature-flags.md) of the directory (`u32`). Both are required. A member sets the bits that it lacks and that a [definition entry](replication-log.md#definition-entries) can enable, before it writes the guard. It refuses a snapshot with any other bit that its own directory lacks, and one whose ledger lacks a migration that it knows. [Peer transfer](../protocol/replication-group.md#fetch-a-snapshot) supplies the SHA-256 over the whole record. The tree itself is transferred [in pieces](../protocol/replication-group.md#fetch-a-table-tree).

`chunkdb.replication.install` contains `CKRI`, version 3 for a directory installation and reserved zero (`u16` each), SHA-256 of the local directory manifest, previous and target applied positions (term then index, each `u64`), six pairs of SHA-256 digests and a final CRC32. Each pair identifies the previous and next state of one component, in order of publication: the table tree by its digest, then the bytes of users, catalog revision, inventory, directory log and applied position. A zero digest represents an absent previous catalog or applied position, and in the first installation of a joined member the absent users file. The next table tree stays in `replication.trees/` until its rename. The other staged successors and the parked previous tables live under `.chunkdb.lock/replication.stage/` until durable retirement of the guard.

At every step one path holds the previous tables and another holds the next ones, so recovery finds its place from the paths. It compares each tree with the inventory that describes it. The inventory moves after the tables, so the live inventory describes the previous tree until then.

Version 2 of the guard is a log installation. It carries only the last two pairs, for the directory log and the applied position, and has the same other fields. An elected leader's `CKME` base uses it when the member already has the catalog that the record names, because the tables, users, catalog revision and inventory stay in place.

Version 4 is a directory installation of a member with synchronous writes. The SHA-256 of `replication.stage/commits` follows the six pairs. That file has the last transaction ID, the retained results and the sections as in the snapshot. Recovery publishes the results and the migration ledger again until the guard is gone. The previous table digest only repeats the live inventory, because the tables have changed since. The new log segment stands under `replication.stage/chunkdb.replication.segments/` and moves right before the header that names it.
