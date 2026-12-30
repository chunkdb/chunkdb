# Replication genesis

Genesis is the checked cut of the stopped directory that became the first member of a [replication group](replication-membership.md). Its digest and the group ID name the group for all members. The others start with an empty directory and copy that of the leader.

The server seals genesis by syncing the selected files and directories before writing `chunkdb.replication.pending`. This decision contains `CKRG`, a version `u16` equal to 2, a kind `u8`, a stage `u8`, the 16-byte data-directory ID, a [membership value](replication-membership.md) with term 0 and no vote, and CRC32 over the preceding bytes. Kind 1 with stage 0 founds the group in this directory, with `--replication-create`. Kind 2 belongs to a directory that [joins a group](#a-directory-that-joins). A reader refuses every other kind and stage, and version 1, which was never released. Startup verifies the decision against the live directory ID and cut. It publishes and syncs the genesis inventory, then the empty directory log, before the manifest acquires the membership. Once the replacement manifest and its parent are synced, the server removes the decision and syncs the parent again.

The genesis digest is SHA-256 over the ASCII domain `chunkdb replication genesis v1`, then the length and serialized root manifest with the group bit cleared and option 3 removed. The next field is the number of inventory entries. Each entry is its relative path length and path bytes with forward slashes, followed by the ASCII type byte `D` for directory or `F` for file. A file adds its length and full contents. All digest lengths and the entry count are little-endian `u64`. Entries are sorted by path. The inventory excludes the root manifest, the root group decision, the directory log with its segments and the genesis inventory. It also excludes root `chunkdb.manifest.tmp.*`, `chunkdb.feature.pending.tmp.*`, `chunkdb.replication.pending.tmp.*`, `chunkdb.replication.log.tmp.*` and `chunkdb.replication.inventory.tmp.*` files, `.chunkdb.lock` entries, and non-root `chunkdb.snapshot.live` and `chunkdb.snapshot.changes` entries. In the root it has only `tables`, entries whose names begin with `chunkdb.` or `.chunkdb.`, and those named like a large chunk. Every other root entry is not part of the group and can change. The entries that count must be regular files or directories.

Genesis excludes the root change marker, applied position and install guard and their atomic temporaries. Standalone users and catalog temporary files already in the genesis cut remain covered by its inventory.

## A directory that joins

An empty directory that [joins a group](../reference/server/replication-group.md#join-a-group) has the decision `chunkdb.replication.pending` before every other file, also before `chunkdb.manifest`. The header and the CRC32 are those above, with kind 2.

| Stage | Data-directory ID | Contents after the header |
|---|---|---|
| 1, requested | 16 zero bytes | The only group ID that will do (16 bytes, zero for any), the ID of the group that was found and asked (16 bytes), then the [member record](replication-membership.md#member-record) of this server with the admitted index 0 |
| 2, admitted | That of the group | Three values, each with its length in front (`u32`): the [membership value](replication-membership.md) with term 0 and no vote, the directory manifest with the bit `quorum_failover` and without option 3, and the 56-byte `chunkdb.catalog` record |

Stage 1 is durable before the server asks the group, so that every later request has the same identity. Stage 2 replaces it once the group has admitted the server, and has everything that the next steps need. The server creates the [commit owner](commit-group-owner.md) and publishes that manifest, so that the directory has the ID and the owner scope of its group. Then it places the catalog record, creates `tables/`, and seals the inventory and the empty log like a founder. The genesis digest of the membership is that of the founder. A joined directory is no cut of it, so nobody compares the two. It has no users file before the first [directory installation](replication-membership.md#guarded-directory-installation).

## Sealed genesis inventory

`chunkdb.replication.inventory` starts with `CKGI`, version `1` (`u16`), reserved zero (`u16`) and the 32-byte SHA-256 of the normalized root manifest used for the genesis digest. The remaining bytes are entries in the same path order as that digest. Each entry contains the path length (`u32`), the path bytes with forward slashes, the ASCII type byte `D` or `F`, the file size (`u64`) and the SHA-256 of the exact file bytes (32 bytes). Directories use zero for size and all digest bytes. The directory log binds the complete inventory file by SHA-256.

Version `2` adds one nonzero `u64` after the manifest digest. This version floor is above every version token of the tables that gave up a name after genesis. A table that later takes such a name opens its version clock at or above the floor. A table installation writes version 2 once its cut has a floor. Binaries that know only version 1 refuse it.

The server streams the inventory while it writes and reads it. Its format limits are `2^32 − 1` bytes per pathname and `2^61 − 1` total bytes for the SHA-256 bit length. Filesystem limits apply. Sealing temporarily holds the sorted path list.

An inventory describes its cut and not the present files, because the tables of a member change with every write. Startup and `chunkdb_verify` check the file against the digest in the directory log and refuse a missing or damaged one. An installation checks it again before it closes a table. An installation of the leader's directory replaces the table records with those of the new tables and uses the old ones to tell which tables it replaces. A decided creation that did not finish compares the whole directory with the genesis digest again.
