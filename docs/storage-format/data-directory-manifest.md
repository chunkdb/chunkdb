# Data-directory manifest

`data_dir/chunkdb.manifest` is 44 bytes plus its options, at most 64 KiB:

| Order | Field |
|---|---|
| 1 | `CKDM` (4 bytes), format tag `2` (`u16`), reserved zero (`u16`) |
| 2 | `incompat`, `ro_compat`, `compat` (`u32` each) |
| 3 | nonzero random `data_dir_id` (16 bytes) |
| 4 | options length (`u32`), options bytes |
| 5 | CRC32 of all preceding bytes (`u32`) |

Options are consecutive `type:u16, length:u16, value:length` entries filling the declared area.
Type 1 is `version_floor:u64`, the lower bound for ordinary table clocks: a new clock starts at or above it, and an existing clock below it is raised to it and synced before its first token.
DROP TABLE raises it to at least the dropped table’s reserved ceiling sampled after draining writers, ALTER TABLE ... RENAME TO to at least the renamed table’s ceiling and SWAP TABLES to at least both tables’ ceilings.
The floor is synced before the name changes so an ordinary table that takes a name never reissues a token of a table that held it.
RENAME and SWAP wait for an in-flight clock extension and include the ceiling that reopening would read from its record.
An exhausted directory floor can still be persisted as an ordinary table's clock ceiling, so the table remains readable and writes that require new local revisions fail with clock exhaustion.
Missing floor is zero; new clocks start at least at 1, and duplicate floor entries or a wrong length are invalid.
Type 2 is the 40-byte commit-owner scope and is present exactly when `commit_groups` is set.
It contains nonzero directory and owner identities (16 bytes each), role `u8` and seven zero bytes; catalog role is 2 and its directory identity equals `data_dir_id`.
Type 3 stores the published group and local member, genesis digest and bootstrap identities when `quorum_failover` is set and membership has been published. Versions 2 through 5 require the checked directory log. Versions 3 through 5 also carry the local term and vote. Version 4 records election admission, and version 5 also synchronous writes. [Replication membership](replication-membership.md)
Type 4 is the replication origin: the group and log position that the data was copied from. It is a record only. It does not make the directory a member, and it needs no feature bit. Rewrites of the manifest, backups of a standalone directory and restores keep it.

| Offset | Replication origin field |
|---|---|
| 0 | format `1` (`u16`), reserved zero (`u16`) |
| 4 | nonzero group ID (16 bytes) |
| 20 | genesis digest of that group (32 bytes) |
| 52 | term (`u64`) and index (`u64`) of the last applied entry, both zero for a copy from before the first entry |
| 68 | digest of the log prefix through that entry (32 bytes) |

The option appears at most once. Format 1 is at least 100 bytes long. A reader ignores the bytes after the first 100 and refuses another format, a shorter value, a zero group ID, or a term and index of which only one is zero.

When creating a catalog or standalone store, the writer syncs each new directory's parent before creating the next directory or publishing the manifest.
On retry it also syncs the parent of the deepest existing directory, whose creation may have been interrupted before that sync.
If the writer has no permission to open that parent, it logs a warning and uses the directory. Whoever prepared the directory must then make its entry durable.
A writer starts fresh catalog creation only when its lock is the sole chunkdb-owned entry.
A checked creation decision permits recovery of its matching manifest temporary files.
Foreign entries such as `lost+found` are preserved.
Read-only opening never initializes the directory.
