# Commit group owner

The owner root is the data directory, or the root of a standalone store; creation, `ENABLE FEATURE 'commit_groups'` and restore write its canonical root, and every owner stays INACTIVE in this build.
The object and journal directories are written only by internal code and tests: no server or tool path publishes an ACTIVE root or appends a journal.
`chunkdb.groups.owner` is the 512-byte [CKGO root](../design/COMMIT_GROUP_OWNER_FORMAT.md); the only canonical form this build writes is the generation-one INACTIVE root, published from an exclusive `.owner-root-<32 hex>` temporary without replacement.
An existing root, or one that arrives during that publication, is admitted only by comparing its exact bytes with that root, and is then synced with the root directory.
`chunkdb.groups.objects/` holds a `.scope` marker and digest-named immutable objects: roots, pages, 128-byte `CKGC` journal inventories and `CKID` ID inventories of at least 164 bytes, in their [native encodings](../design/COMMIT_GROUP_FORMAT.md#journal-header-and-certified-inventory).
`chunkdb.groups.journal/<32 hex journal id>-<16 hex generation>` is one journal generation: a 64-byte `CKGJ` header followed by `CKGR` records, named from the admitted journal context.
Each temporary is synced before its no-replace publication, the published name is reopened and checked against the temporary's native object and exact bytes, and the file and then its directory are synced; a name is durable only after that directory sync.
Every byte at or below an inventory's certified cut must match its digest and last record; any failure there is damage.
Above the cut, a final record whose header or final checksum fails, or that extends past the end, is an interrupted append only when no later checksum-valid record header follows, as for live WALs.
That rule shares the live-WAL limit: a crash that loses an earlier unsynced record while a later one survives is refused, not repaired.
A checksum-valid record with an invalid structure, a seal record, conflicting decisions and a receipt without its matching decision are damage.
No path truncates a journal tail in this build.
The internal coordinator can stage a generation-two ACTIVE root object that names an empty journal generation, but it never replaces the canonical INACTIVE root.
Internal discovery checks the managed live WAL namespace and streams complete GROUP frames from each pinned generation. A companion check binds each discovered frame to its exact changed member in a checked decision. Ordinary WAL replay still refuses those frames. [Group recovery design](../design/COMMIT_GROUP_RECOVERY.md#first-use-and-complete-discovery).
Details are in [artifact I/O](../design/COMMIT_OWNER_ARTIFACT_IO.md).
