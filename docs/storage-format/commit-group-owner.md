# Commit group owner

The `commit_groups` feature binds a directory and its tables to one owner. The owner root is the data directory, or the root of a standalone store. Creation, `ENABLE FEATURE 'commit_groups'` and restore write `chunkdb.groups.owner` there. Its only state is INACTIVE. Cross-table commits and commits with a request ID use the [directory decision](transaction-intents.md#cross-table-decisions), which is bound to this owner.

The writer publishes the file from an exclusive `.owner-root-<32 hex>` temporary without replacement and syncs the file and its directory. An existing file is accepted only when its bytes equal the expected root. A missing or different file beside a manifest that claims `commit_groups` is damage. Startup also refuses an owner file that no manifest claims, unless a pending creation or activation decision owns it. The owner is never recreated after its manifest was committed.

## Scope

Each manifest stores the owner scope in 40 bytes: directory identity (16 bytes), owner identity (16 bytes), role `u8` (1 standalone, 2 catalog) and seven zero bytes. Both identities are nonzero. A catalog's directory identity is its data-directory ID, and every table repeats the catalog's scope.

## Owner file

`chunkdb.groups.owner` is 512 bytes. Integers are little-endian.

| Offset | Encoding | Value |
|---|---|---|
| 0 | 4 bytes | `CKGO` |
| 4 | u16 | Tag 1 |
| 6 | u8 | Object kind 1, owner root |
| 7 | u8 | Role from the scope |
| 8 | u64 | File length, 512 |
| 16 | 16 bytes | Directory identity |
| 32 | 16 bytes | Owner identity |
| 48 | u64 | Generation 1 |
| 56 | u32 | Zero |
| 60 | u32 | CRC32 over bytes 0 through 59 |
| 64 | 444 bytes | Zero. The first of these bytes is state 0, INACTIVE. |
| 508 | u32 | CRC32 over bytes 0 through 507 |

## Transaction counter

The owner marker `chunkdb.transactions.owner` is this 96-byte record at generation 1. The slot `chunkdb.transactions` starts with the current one.

| Offset | Encoding | Value |
|---|---|---|
| 0 | 4 bytes | `CKTC` |
| 4 | u16 | Tag 1 |
| 6 | u8 | Role from the scope |
| 7 | u8 | Zero |
| 8 | u64 | Record length, 96 |
| 16 | 16 bytes | Directory identity |
| 32 | 16 bytes | Owner identity |
| 48 | 16 bytes | Counter owner, equal to the owner identity |
| 64 | u64 | Generation, starting at 1 |
| 72 | u64 | Exclusive transaction ID ceiling, equal to the generation |
| 80 | 12 bytes | Zero |
| 92 | u32 | CRC32 over bytes 0 through 91 |

A transaction ID is reserved when it is below the ceiling. Replay outside the directory decision refuses WAL frames that carry a GROUP TLV.

The [group recovery design](../design/COMMIT_GROUP_RECOVERY.md) and [owner format design](../design/COMMIT_GROUP_OWNER_FORMAT.md) describe the owner states that no command enables.
