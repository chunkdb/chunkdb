# Replication membership

The opt-in directory incompatibility bit `0x8000` is `quorum_failover`. The creation of a group sets it before the server seals the genesis cut, so an interrupted creation leaves the bit without a membership.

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

Flag bit 0 marks a section that a reader must understand. A member keeps an unknown section without the flag in every rewrite. Type 1 was a list of members that only development builds wrote, and it is refused. Create such a group again.

Section 2 is required and belongs to a joined member. It has the admitted index (`u64`, at least 2), which is the index of the log entry that added the member, and the endpoint of the leader that admitted it (text). The member shows the index to the others until its own log names it. It asks at the endpoint for its place while no member connects to it. A founder has no such section.

The root manifest CRC32 covers the option. An absent option with the bit set means that the creation is not finished. The option requires the bit and appears at most once. The server publishes it after it seals the [genesis cut](replication-genesis.md).

At log index 0 a founder is the only voter, and a joined member knows no member before its first directory. Until then its log is empty, it has no users file, and it stores no entry.

The member digest binds the log files to this directory. It is SHA-256 over the ASCII domain `chunkdb replication member v1`, the group ID, the genesis and the identity.

## Local term and vote

The manifest records the current term and vote. Both change together in one checked replacement, and their fields always have the same size, so a vote also fits into a full manifest. The record cannot have a term while the decision of a creation is pending.

The term never decreases, and a vote never changes within its term. Startup compares the term with the last durable entry of the log. A log ahead of the term is damage.

## Member record

One record describes one member. The same bytes are in election records, in a request to join and in the greeting of a [peer session](../protocol/replication-group.md#peer-sessions).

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

## Applied position and change marker

`chunkdb.replication.applied` is the 140-byte applied-position record. Its fields are `CKMP`, version `1` (`u16`), reserved zero (`u16`), receiving directory ID (16 bytes), member digest (32 bytes), SHA-256 of `chunkdb.replication.inventory` (32 bytes), applied term and index (`u64` each), the applied-prefix SHA-256 (32 bytes), and CRC32 of the preceding bytes (`u32`). Absence represents term 0 and index 0. A stored position must match the committed [prefix](replication-log.md#prefix-digest). All tables and [retained request IDs](request-ids.md) are durable through its index.

`chunkdb.replication.apply` is the 76-byte marker of the last [compaction](replication-log.md#maintenance-entries) or [definition entry](replication-log.md#definition-entries) that began here. It contains `CKMA`, version `1` (`u16`), reserved zero (`u16`), receiving directory ID (16 bytes), term and index (`u64` each), SHA-256 of the committed payload (32 bytes), and CRC32 of the preceding bytes (`u32`). It is replaced and synced before the first effect of that entry, after the earlier writes of the entry's tables are durable, except those of a table that it drops. The marker is never retired, and a directory installation leaves it in place. It means that the entry is committed, that every such entry before it is finished, and that every later one has not begun. A marker at or below the applied position has no effect. Above it, the directory log must hold the entry with the same term and payload digest, or the member does not start. The next start then [finishes this entry](../design/SYNCHRONOUS_WRITES.md#the-change-marker).

## Election catalog records

A member stores election records in its [directory log](replication-log.md). Each one lists all members, so the newest record in a log says who belongs to the group. A record begins with `CKME`, version `2` (`u16`) and its kind (`u16`), and has at most 64 KiB. Version 1 was never released, and no reader accepts it. Sections follow, each with a type (`u16`), flags (`u16`), a length (`u32`) and its bytes. Flag bit 0 marks a section that a reader must understand.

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

The digest of the users file is that after every entry before the record, whether the member that writes or stores the record has applied them or not. An [entry that changes users](replication-log.md#definition-entries) names the digest before and after it, so the digests of a log form one chain. The catalog revision file never changes in a group.

The configuration index is the index of the entry that last changed the members, and 1 for the founder. In kinds 2, 3 and 4 it is the index of the record itself, in a term start the earlier value. It stays the same when that entry leaves the log. During a joint change every decision needs a majority of the voters and another one of the incoming voters. Only one change is in flight at a time.

There is no list of removed members. A member that the latest and the committed configuration both lack is removed if the committed log reaches its admitted index. Its identity never returns, because a member that lost its votes could vote twice in one term. Only a server that had not heard of its admission can ask again with the same identity. It has voted in no term, and a new record gives it a new admitted index.

## Guarded directory installation

A member that needs the directory of its leader gets a snapshot with the metadata and the digest of a table tree. It stages the tree, checks it, and switches to it under a guard.

The records of a tree are the inventory entries below `tables/`, in the same order and encoding. The tree digest is SHA-256 over the ASCII domain `chunkdb replication tables v1` followed by those records. A member therefore names its live tables from its own inventory. The tree must hold native WAL tables, so a shared durability log or a pending native WAL conversion is refused. Locks and live snapshot coordination files stay local. Before publication the member checks table names, epochs, ownership, manifests, clocks and chunk files. A table that keeps its epoch must also keep its lineage and cannot regress. Before the switch the version floor of the directory rises to that of the snapshot if it is lower.

A staged tree lives in `.chunkdb.lock/replication.trees/<name>/`, where the name is the first 16 bytes of the tree digest in lowercase hex. The directory holds the encoded `records` and the files under `tables/`. A transfer fills `incoming/` with the same layout and renames it after syncing the complete tree. The next attempt continues from the end of a file in `incoming/` that is shorter than its record. If the finished file does not match its digest, those bytes belonged to an earlier tree, and the file is fetched again from its start. Keep `.chunkdb.lock` with a stopped member that has a pending installation.

The peer snapshot starts with `CKRS`, version 4 and reserved zero (`u16` each), group ID (16 bytes), genesis digest (32 bytes), included term and index (`u64` each) and the prefix digest through that position (32 bytes). A `u32` length and an [election record](#election-catalog-records) follow, which states the members, users and catalog there. Then come the digest of the tree (32 bytes), the length of its records, the total length of its files and the version floor (`u64` each). A `u32` table count and that many names with epochs describe the namespace. A name is a `u8` length and its bytes, and an epoch is 16 bytes. A `u32` length with the users file and the 56-byte catalog record follow, because the election record holds only their digests. Then follow the last transaction ID (`u64`), a `u32` count and that many [retained request results](request-ids.md), each with a `u32` length. Sections follow to the end, each with a type (`u16`), flags (`u16`), a length (`u32`) and its bytes, in ascending type. Flag bit 0 marks a section that a reader must understand. Section 1 has the bytes of the [migration ledger](named-migrations.md), or none without one. Section 2 has the incompatible [feature bits](feature-flags.md) of the directory (`u32`). Both are required. Section 3 has the bytes of [`chunkdb.ranges`](ranges.md) and is there exactly with the feature `range_parts`. The member writes them with the ID of its own directory. The parts in the tree must be those that the records ask for. A member sets the bits that it lacks and that a [definition entry](replication-log.md#definition-entries) can enable, before it writes the guard. It refuses a snapshot with any other bit that its own directory lacks, and one whose ledger lacks a migration that it knows. [Peer transfer](../protocol/replication-group.md#fetch-a-snapshot) supplies the SHA-256 over the whole record. The tree itself is transferred [in pieces](../protocol/replication-group.md#fetch-a-table-tree).

`chunkdb.replication.install` contains `CKRI`, version 4 and reserved zero (`u16` each), SHA-256 of the local directory manifest, previous and target applied positions (term then index, each `u64`), six pairs of SHA-256 digests, the SHA-256 of `replication.stage/commits` and a final CRC32. Each pair identifies the previous and next state of one component, in order of publication: the table tree by its digest, then the bytes of users, catalog revision, inventory, directory log and applied position. A zero digest represents an absent previous applied position, and in the first installation of a joined member the absent users file. `replication.stage/commits` has the last transaction ID, the retained results and the sections as in the snapshot. Recovery publishes the results, the migration ledger and the ranges again until the guard is gone. The next table tree stays in `replication.trees/` until its rename. The other staged successors and the parked previous tables live under `.chunkdb.lock/replication.stage/` until durable retirement of the guard.

At every step one path holds the previous tables and another holds the next ones, so recovery finds its place from the paths. The inventory moves after the tables, so the live inventory names the previous tree until then. The contents of the previous tables are not compared with it, because they have changed since. The new log segment stands under `replication.stage/chunkdb.replication.segments/` and moves right before the header that names it. Other guard versions belong to development builds and are refused.
