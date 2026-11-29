# Storage format

This reference describes the files written by chunkdb; format version numbers below belong to individual records.
All integers are little-endian; `uN` and `iN` denote unsigned and signed N-bit integers, and byte lengths count bytes rather than characters.
CRC32 uses the reflected polynomial `0xEDB88320`, initial value `0xFFFFFFFF`, and final XOR `0xFFFFFFFF`; checksums are stored as `u32`.
See [compatibility](COMPATIBILITY.md), [durability](DURABILITY_CONTRACT.md), [CQL](CQL.md), and [backup](BACKUP.md) for their user-visible contracts.
Pipelined statements follow the same WAL and transaction record rules as individually submitted statements. Reply batches apply to the [network transport](PROTOCOL.md).

## File permissions

On Linux and macOS, directories chunkdb creates have mode 0700 and files have
mode 0600. On Windows, creation supplies a protected ACL granting full access
only to the effective user who creates the object; inherited grants are excluded.
The filesystem must support persistent ACLs (for example, NTFS); creation is
refused on filesystems such as FAT that ignore security descriptors.
This applies to data, staging, writer locks, WALs, images, metadata and backups.
Failure to apply these protections is an error.

Existing directory and data-file permissions are not changed in place; newly
written replacements use the private creation permissions above. On server startup,
an existing `chunkdb.users` is restricted to mode 0600 or an owner-only Windows
ACL before the registry reads it, with an info log when permissions change.
Read-only opening leaves the file and its permissions unchanged and logs a warning when it is not owner-only.
Use the same operating-system account for later starts and offline tools.

## Directory layout

```text
data_dir/
  chunkdb.manifest                    data-directory identity, features, version floor
  chunkdb.catalog                     catalog epoch and revision of WATCH CATALOG, with catalog_revision
  chunkdb.users                       user verifiers and grants, when authentication is configured
  chunkdb.migrations                  completed named migration records, when present
  chunkdb.migration.pending           decided migration, or DROP TABLE or RENAME TO grant change, awaiting completion, when present
  chunkdb.groups.owner                commit owner root, initially INACTIVE
  chunkdb.bootstrap.pending           creation decision, until creation completes
  .chunkdb.lock/                      writer-process lock
  .chunkdb.staging/                    table creation, restore and promotion staging
  .chunkdb.table_generation           checked generation of guarded table moves, when present
  .chunkdb.dropped/                    tables renamed out of the catalog
  .chunkdb.backups/                    temporary pinned backup files
  chunkdb.groups.objects/             commit group owner objects, not created by this build
  chunkdb.groups.journal/             commit group journal generations, not created by this build
  chunkdb.swap.pending                interrupted guarded table swap or promotion, when present
  tables/.chunkdb.swap.<16 hex>/      parked table during a guarded swap
  .chunkdb.archive/                    WAL archive files waiting to be shipped, and the chain file
  tables/<name>/
    table.manifest                    identity, geometry, options, schema history
    chunkdb.version                   reserved revision ceiling
    chunkdb.snapshot                  checked writer-session crash fence
    chunkdb.snapshot.live             volatile mapped artifact generation
    chunkdb.snapshot.changes          volatile coordinate change ring
    .chunkdb.lock/snapshot.writer     writer-lifetime coordination lock
    .chunkdb.lock/snapshot.owner      lock that excludes a second writer
    .chunkdb.initialized              checked revision-clock initialization marker
    .chunkdb.intents/                  conditional and transaction recovery intents
    chunkdb.slots                     persisted feed slots, when present
    chunkdb.index                     checked shard inventory and deletion floor
    .chunkdb.feed/                     archived WALs and base images
    L_<lx>_<ly>/C_<cx>_<cy>.chk         checkpoint image
    L_<lx>_<ly>/C_<cx>_<cy>.wal         live delta log
    L_<lx>_<ly>/chunkdb.index          checked coordinate decisions, when listed
    indexes/<id>/owner                checked index directory ownership
    indexes/<id>/manifest             secondary index manifest (internal format)
    indexes/<id>/run-<generation>     secondary index run
    .chunkdb.quarantine/               chunk files chunkdb_admin quarantine set aside
```

Unless prefixed with `data_dir/`, paths below are relative to a table directory.
Coordinates are signed and contain exactly the table's two or three active axes.
Three-dimensional names append `_<z>` to each large-directory and chunk stem.
Large-chunk coordinates are floor division by the manifest's large-chunk dimensions.
Noncanonical names, wrong axis counts, or artifacts placed in another large directory are invalid.
SHOW TABLE STATS reports the lengths of these live images, WALs and index files. The local feed archive contributes to `archive_bytes`. The archiver samples continuous archive WALs separately by table epoch at the directory destination or in command staging and publishes the count as `wal_archive_bytes`. See [Table stats](reference/CHUNKS.md#table-stats).

The exclusive writer's `data_dir/.chunkdb.lock/writer.meta` holds its identity and heartbeat. The `heartbeat_ms` field is an unsigned decimal Unix timestamp in milliseconds, refreshed every 250 ms while the writer holds the lock.
The reader accepts up to 4096 bytes. The last record remains after shutdown and its timestamp is diagnostic. A writer can archive a stale local record in the same directory as `writer.meta.stale.<unix_ms>`. See [writer ownership](DURABILITY_CONTRACT.md#writer-ownership).

The catalog's directory names match `[a-z0-9][a-z0-9_-]{0,63}`, excluding `con`, `prn`, `aux`, `nul`, `com0`–`com9` and `lpt0`–`lpt9`; CQL identifiers follow the grammar in [CQL](CQL.md).
Entries in `tables/` with invalid names are ignored; a table directory with a valid name and no manifest is damage.

Creation prepares a complete table under `.chunkdb.staging/`, publishes it by a rename that cannot replace an existing table, then syncs both parents.
RESTORE TABLE builds its table the same way: it copies the backed-up table under `.chunkdb.staging/`, rebinds it to a new epoch and syncs it before that rename.
`chunkdb_restore --table` does the same offline; with `--area` it first removes from the copy the images, WALs and coordinate-index records of chunks outside the area, rewriting each changed log and the inventory with synced atomic replacement.
When the named backup path is missing at source resolution, RESTORE TABLE returns INVALID_ARGUMENT before creating a staged table.
If the destination enables `write_tags`, RESTORE TABLE can add that bit to the staged table manifest after validating the backup and its WALs under their source feature masks.

During `--until-revision` and `--until-time`, the destination's `.chunkdb.restore.incomplete` starts with the ASCII string `chunkdb archive revision restore` and a newline. It then contains a phase byte (0 for staging, 3 for installed), zero or more entries, and a little-endian CRC32 over the preceding bytes. Phase 3 inserts three 32-byte digests after the phase byte in order. They hold the selected catalog seal's coverage, the request SHA-256, and the installed catalog SHA-256. The request hash covers the serialized source backup marker, the seal coverage, a selector byte (0 for revision, 1 for time), the requested point as a little-endian `u64`, the canonical backup and archive paths (each a little-endian `u64` length followed by UTF-8 bytes), then the table selector bytes. The catalog hash covers the directory manifest's SHA-256 followed by each table in name order, with a name length `u8`, its name, and the table manifest's SHA-256. Phases 1 and 2 from earlier builds lack the new request or catalog identity and cannot complete publication automatically.

Each ancestor created by offline restore starts with `.chunkdb.restore-parent`, containing the four bytes `CKRP`. Restore syncs the directory containing that ancestor before removing the marker and syncing the ancestor itself. A private sibling `.chunkdb.restore-cleanup.<hex32>` isolates an incomplete entry before restore verifies its identity and removes it. An interrupted attempt can leave that private directory for inspection.
Each ownership entry has a name length `u8`, the top-level name bytes, a native volume or device `u64`, and a 16-byte native file identity. POSIX stores the inode as a little-endian `u64` followed by eight zero bytes. The catalog manifest is the last installed entry. The guard is removed when publication completes.

SWAP TABLES syncs both tables' WALs, closes them, and marks their slots to resync.
Linux and macOS exchange the directories atomically and sync `tables/`. Windows uses the [swap guard](#table-directory-guard).
RENAME TO syncs the table's WAL, closes it, renames `tables/<a>/` to `tables/<b>/` without replacing an entry and syncs `tables/`; a crash leaves the table under one name, with its files unchanged.
DROP raises and syncs the root version floor before moving the closed table into `.chunkdb.dropped/`.
The rename commits the drop. A writer with the exclusive lock can finish deletion at startup.
Writer startup recovers decided migrations and then a pending swap or promotion before interrupted-table cleanup and table opening.
Startup and RECOVER TABLE only remove interrupted entries from `.chunkdb.staging/` and `.chunkdb.dropped/` while holding the catalog's exclusive writer lock.
Catalogs using the multiple-process option hold a shared OS lock on the same `.chunkdb.lock/writer.lock` for their writable session after manifest initialization. Shared catalog writers can coexist, leave interrupted entries in place, and exclude an exclusive writer that would clean them up.
RECOVER TABLE finishes a pending swap or promotion that names the table, cleans up that table's entries when it holds the writer lock, then opens `tables/<name>/` when it exists.
It never completes a decided migration; a pending decision fences the catalog until writer startup.
A failed sync of a live artifact or its directory fences the open table. A temporary file whose sync fails before publication is discarded. A visible commit intent whose directory sync failed is left in place for the next writer recovery.
A fresh catalog has no tables.

Writers discover and replay table artifacts during admission. Resident chunks load lazily.

### Table directory guard

`data_dir/chunkdb.swap.pending` is an owner-only decision record with the following fields in order. Integers are little-endian.

| Field | Encoding |
| --- | --- |
| Header | `CKSW`, version `u16` = 1 for swap or 2 for promotion, reserved `u16` = 0 |
| Data directory | 16-byte directory identity |
| First table | Name length `u8`, name bytes, 16-byte table identity |
| Second table | Name length `u8`, name bytes, 16-byte table identity |
| Parked suffix | 8 bytes, rendered in byte order as 16 lowercase hex digits |
| Promotion seal (version 2) | Inventory length `u64`, 32-byte SHA-256 of the inventory, manifest length `u64`, 32-byte SHA-256 of the final successor manifest |
| Checksum | CRC32 `u32` over all preceding bytes |

Table names follow the directory name rules above. A swap has two names in strictly increasing order. A promotion repeats the same name with the old follower identity first and the staged primary identity second.
All identities are nonzero, and the two table identities differ.
Publication syncs the temporary file, moves it to the pending name without replacement, and syncs the data directory.
Windows moves the first table to `tables/.chunkdb.swap.<suffix>/`, the second to the first name, and the parked table to the second name. Each move refuses an existing destination.
After syncing `tables/`, it removes the guard and syncs the data directory again.
Writer recovery validates the directory identity and both table manifests, determines the next move from the identities found at the three paths, writes a fresh copy of the guard, and finishes the remaining steps.
The parked table is part of the catalog's owner scope and epoch checks before recovery.

For promotion, the successor starts at `.chunkdb.staging/<name>.<suffix>/`. Publication checks that each rename source and its destination parent share a device or volume. The guard checks that the successor is a primary of the recorded new epoch and that its lineage names the recorded follower epoch. Both manifests must belong to the directory's commit owner scope when one is present. Recovery requires the version 2 seal for promotion.
Recovery accepts three layouts in order. The follower is under `tables/<name>/` and the successor is staged. The follower is parked at `.chunkdb.staging/<name>.<suffix>.old/` and the successor is staged. The follower is parked and the successor is under `tables/<name>/`.
The sibling `.chunkdb.staging/<name>.<suffix>.inventory` uses the `CKBP` version 1 backup inventory encoding with a zero creation time and no table cuts. It records the relative path, length and CRC32 of every regular file in the prepared successor except `table.manifest`, which the guard seals separately. The writer syncs the inventory and final manifest before publishing the guard. The verifier and writer recovery check the seal, the exact set of files, their lengths and checksums, and the successor's storage records. Writer recovery checks these before moving either directory. Damage keeps the guard pending and preserves the follower. If the first move is refused and both original paths are still confirmed, the writer removes the guard and syncs the data directory before keeping the follower.
The move that parks the follower is synced in both parent directories before the path is reused. Both parents are synced again after the successor moves in. The guard is then removed and the data directory synced before the parked follower is eligible for staging cleanup.
The successor uses the existing lineage and name-floor options, and omits follower option 14. Its staged clock record holds the fork revision plus one. Opening the primary raises the live clock above its name floor when needed.
Secondary index definitions stay in the sealed manifest. The copy omits derived index files, which writer open rebuilds under the new epoch.

If the guard is absent on exclusive writer startup, recovery syncs the data directory before a later operation can reuse a name or discard staging.
An invalid record or layout refuses writer startup and leaves the record in place.
Windows, Linux and macOS builds recognize the guard. It uses no feature bit. Builds that support only `CKSW` version 1 refuse a pending version 2 promotion.

`.chunkdb.table_generation` is a 24-byte record containing `CKDG`, a 16-byte generation identity and a little-endian CRC32 `u32` over the first 20 bytes. Before moving a guarded directory, the writer replaces and syncs this record after the guard is durable. Read-only startup samples the generation, which may be absent, before checking for a guard and again after opening the table inventory. It refuses to start if either guard check finds a pending decision or the generation changed. Multi-process startup also refuses a pending guard.

## Feature flags and manifests

Manifests, images, and WAL headers carry three `u32` feature sets: `incompat`, `ro_compat`, and `compat`.
Unknown `incompat` bits refuse opening; unknown `ro_compat` bits permit only read-only opening; unknown `compat` bits may be ignored.
The server opens read-write and therefore refuses either of the first two unknown sets; with `--read-only` it refuses only unknown `incompat` bits.

<!-- Next free incompatibility bit is 0x2000. -->

| Bit mask | Feature | Scope and owned metadata |
|---|---|---|
| `0x1` | `feed_slots` | Tables use durable feed slots, USER WAL metadata, and collection-frame flags. The bit remains set after slot removal. |
| `0x2` | `migrations` | Directory enables named migrations. |
| `0x4` | `table_lineage` | Tables record the immediate restore parent epoch and completed fork revision. |
| `0x8` | `slot_filters` | Tables record stable projection IDs and slot filters. |
| `0x10` | `feature_activation` | Directory records checked feature activation decisions. |
| `0x20` | `chunk_model` | Directory and tables own dimensional geometry, both column domains, sectioned forms, and retained coordinate decisions. |
| `0x40` | `commit_groups` | Directory and tables own checked group decisions, grouped WAL metadata, durability receipts and retained result identities. |
| `0x80` | `catalog_revision` | Directory owns `chunkdb.catalog`. A build without it would change the catalog without recording a revision, so it must refuse the directory. |
| `0x100` | `slot_partitions` | Directory and tables own the partition format of `chunkdb.slots`. |
| `0x200` | `messages` | Directory and tables own MESSAGE WAL TLVs. |
| `0x800` | `wal_archive` | Directory owns continuous WAL archive chains. Archiving must be enabled explicitly. |
| `0x1000` | `secondary_indexes` | Directory records explicit index activation. Tables with index definitions record option 17. |
| `0x4000` | `wal_archive_time` | Directory owns the durable time floor for certified WAL archive bounds. |
| `0x400` | `write_tags` | Directory and tables own WRITE_TAG WAL TLVs. |

`commit_groups` also requires an immutable manifest owner scope and the checked canonical `chunkdb.groups.owner`. A missing claimed owner is damage.
Envelopes of 1.x and of development builds of 2.0 are refused before any artifact changes; such a data directory must be recreated.

New directories enable every registered baseline feature before serving requests.
A directory adds bits through explicit `ENABLE FEATURE` or by starting a writer with WAL archiving enabled; slot creation and migrations never enable missing bits.
An image's or WAL header's features must be a subset of its table manifest's features.
Unknown option, image-section, WAL-TLV, or WAL-record types may be skipped only when an enclosing feature set has an unknown bit.
WAL parsing also considers the manifest’s features.

Skipping still validates bounds and checksums; unknown section/frame flag bits are invalid.
A `compat` extension can be discarded by a writer that does not understand it.

### Data-directory manifest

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

A writer starts fresh catalog creation only when its lock is the sole chunkdb-owned entry.
A checked creation decision permits recovery of its matching manifest temporary files.
Foreign entries such as `lost+found` are preserved.
Read-only opening never initializes the directory.

### Catalog revision

`data_dir/chunkdb.catalog` is 56 bytes (docs/design/CATALOG_REVISION.md):

| Order | Field |
|---|---|
| 1 | `CKCR` (4 bytes), format `1` (`u16`), flags (`u16`): bit 0 in progress, other bits zero |
| 2 | nonzero catalog epoch (16 bytes) |
| 3 | revision (`u64`) |
| 4 | startup digest (16 bytes), the first 16 bytes of SHA-256 over the ASCII bytes `slot_areas` followed immediately by `watch_channel`, both without terminators, then the defaults for `--feed-buffer-bytes` and `--slot-max-bytes` in that order (each a little-endian `u64`), then the wire-encoded user record maps WATCH CATALOG shows, in name order |
| 5 | reserved zero (`u32`) |
| 6 | CRC32 of all preceding bytes (`u32`) |

With `catalog_revision` enabled, a server replaces the record atomically with file and directory sync.
A shared writer marks the record before its first catalog decision if it found the record unmarked, and leaves the mark for the next exclusive writer.
A catalog statement marks the record before entering its decision and records its revision before publishing it.
An exclusive writer that cancels a marked statement before its decision clears the mark at the current revision once no other statements are running and no unread tables need the mark.
A start writes no record and advances past the stored revision if the record is marked or the startup digest differs.
A whole-catalog read advances again while the record is marked or still behind the startup revision.
A missing or unreadable record starts a new epoch at revision 0, written by the first mark or read.
Backups do not copy it, so a restored directory starts a new epoch.

### Table manifest

`table.manifest` is 80 bytes plus its options and two schema areas, at most 1 MiB:

| Order | Field |
|---|---|
| 1 | `CKMF` (4 bytes), format tag `5` (`u16`), reserved zero (`u16`) |
| 2 | three feature sets (`u32` each) |
| 3 | dimensions `u8` (2 or 3), three zero bytes, large x/y/z and regular x/y/z sides (`u32` each) |
| 4 | nonzero random table `store_id` (16 bytes), also the feed epoch |
| 5 | options length (`u32`), options bytes |
| 6 | block-schema length (`u32`), block-schema bytes |
| 7 | chunk-schema length (`u32`), chunk-schema bytes |
| 8 | CRC32 of all preceding bytes (`u32`) |

Large-chunk dimensions count regular chunks; regular-chunk dimensions count blocks.
Geometry is fixed by this manifest; conflicting requested geometry refuses opening before artifacts change.
Inactive z side lengths are 1, and inactive coordinates are zero.
A complete empty `chunkdb.index` is durable before publishing the manifest or catalog name; a missing inventory is damage.
Publication syncs a temporary file, uses no-replace rename or an exclusive hard link, and syncs the directory; replacements sync the new file and directory too.

Schema and option changes and feature activation replace the manifest atomically.
Incorrect magic/version, reserved fields, sizes, checksum, geometry, identity, or schema refuse opening.

Options use the same TLV layout as the root manifest:

<!-- Next free table manifest option is 18 (17 for index definitions, 7 retired). -->

| Type | Value | Default |
|---|---|---|
| 1 | durability `u8`: 0 relaxed, 1 fsync-wal, 2 fsync-checkpoint | 0 |
| 2 | checkpoint update interval `u64`, positive | 256 |
| 3 | checkpoint WAL-byte threshold `u64`, positive | 1048576 |
| 4 | WAL group-commit updates `u64`, positive | 8 |
| 5 | checkpoint compression `u8`: 0 none, 1 zrle | 0 |
| 6 | VARS-byte limit per chunk `u64`, 13–67108864 | 1048576 |
| 8 | live feed/watch byte limit `u64`, positive | current catalog/server default (67108864 unless configured) |
| 9 | retained byte limit per durable slot `u64`, positive | current catalog/server default (1073741824 unless configured) |
| 10 | immediate restore parent epoch, 16 nonzero bytes | absent |
| 11 | completed fork revision `u64`, including zero | absent |
| 12 | table file byte limit `u64`, positive | absent (no limit) |
| 13 | `expire_column`: block column ID `u32`, nonzero, of an unsigned 64-bit column | absent: no expiry |
| 14 | follower base revision `u64`, including zero | absent |
| 15 | name floor `u64`, positive | absent |
| 16 | immutable 40-byte commit-owner scope | required exactly with `commit_groups` |
| 17 | secondary index definitions, required with table feature `secondary_indexes` (`0x1000`) | absent (no indexes) |

Catalog tables repeat their directory's exact scope and require its admitted directory context when opened.
A standalone table uses role 1 with its own `store_id` as the scope's directory identity; opening an isolated catalog table does not infer standalone ownership.
Scope is separate from mutable options and survives schema, option, lineage and name-floor replacements.

Each known option appears at most once; absent options take defaults, and incorrect lengths or values are invalid.
Types 8 and 9 are written only for explicit table overrides; leaving them absent preserves inheritance across restart and unrelated option changes.
Type 7 is not a known option.
Type 13 is written only while the table has an `expire_column`; a manifest whose type 13 names no unsigned 64-bit block column, or one a pending narrowing changes, is refused, and so is any change that would write one.
Type 12 is written only while the table sets a limit; a build without it refuses to open such a table until `ALTER TABLE ... SET max_disk_bytes = 0` removes it.

Type 15 is the name floor: SWAP TABLES, ALTER TABLE ... RENAME TO and RESTORE TABLE write the directory version floor there for an ordinary table, synced before the name changes, when it is higher than the table's name floor.
A written chunk whose stored revision is below it reports the name floor as its version to clients and to IF VERSION; its stored revision keeps its value, and the table's clock opens strictly above the name floor.
A build that does not know type 15 refuses the manifest.
SWAP TABLES, ALTER TABLE ... RENAME TO and online RESTORE TABLE refuse an effective name floor that leaves too little space for a reservation above it before publishing an ordinary table under the new name.
Types 10 and 11 belong to incompatibility feature `table_lineage` (`0x4`) and must appear together.
The parent epoch differs from the table's current epoch; the fork revision preserves its exact unsigned value.
New tables omit both fields.
Schema and option replacements preserve lineage, the follower marker, the name floor, secondary index definitions and unknown compatible option entries.
Restore writes its checked fork-successor clock before publishing the new epoch and immediate-parent fields, and the restored table opens at least at the directory version floor and above its name floor.
Committed image and WAL revisions retain their numeric values; reserved tokens belonging to the parent epoch do not set the restored frontier.

Type 14 marks a follower table, which changes only through APPLY; its store id is the primary's epoch.
A build that does not know type 14 refuses to open the table.
At a start the follower's completed revision is the higher of the base revision and the highest revision its coordinate index recovers; its version clock starts above it, below the persisted ceiling when that is higher.
A follower reports the primary's versions and opens its clock independently of the directory version floor and the table name floor.

### Feature activation decision

`chunkdb.feature.pending` belongs to directory incompatibility feature `feature_activation` (`0x10`).
New decisions use checked version 2:

| Order | Bytes |
|---|---|
| 1 | `CKFA`, version `u16` = 2, reserved zero `u16` |
| 2 | directory identity, 16 bytes |
| 3 | one registered incompatibility bit `u32`, target count `u32` |
| 4 | owner scope, 40 bytes: required for `commit_groups`, otherwise all zero |
| 5 | per target: name length `u8`, name bytes, table identity, 16 bytes |
| 6 | CRC32 `u32` over every preceding byte |

Targets appear in strictly increasing name order and cover the complete table inventory.
`feature_activation` itself uses one atomic root-manifest replacement and cannot appear as the journal's activation bit.
Names follow table-name rules; identities are nonzero.
The maximum target count is 65536; the file cannot exceed 16 MiB.
Historical tag-1 decisions omit the scope field and remain readable for known nongroup features; tag 1 cannot activate `commit_groups`.
Malformed bounds, reserved fields, ownership, identities, inventory, or checksums prevent publication.

Recovery validates every target before changing a manifest, then unions the recorded bit into its registered owners.
Directory-only migrations do not copy their bit into table manifests.
It preserves current schema, options, lineage, and other feature masks.
Every replacement and affected directory is synced before the journal is removed and its parent directory is synced.

Initial owner creation uses the bounded `chunkdb.bootstrap.pending` CKGB decision, whose complete target manifest fixes both identities before publication.
The checked empty inventory and generation-one INACTIVE owner are durable before the manifest claims them; only then is the decision removed and its directory synced.
The owner is a 512-byte CKGO root with no selected references or counter in this initial state.
Read-only startup refuses pending bootstrap, and recovery never recreates an owner lost after its manifest was committed.
A manifest or inventory temporary in a directory without a manifest or a decision refuses opening and is left in place.
The exact owner and creation envelopes are specified in [owner format](design/COMMIT_GROUP_OWNER_FORMAT.md) and [bootstrap format](design/COMMIT_OWNER_BOOTSTRAP.md).
An interrupted replay repeats these unions without restoring stale manifest images.

### Schema area and history

Each schema begins with `schema_version:u64` (1–65536), `next_column_id:u32`, and `column_count:u32`, followed by that many columns.
The block domain has 1–1024 columns; the chunk domain permits 0–1024 columns.
Each column is encoded in this order:

| Field | Encoding |
|---|---|
| column ID | `u32`, unique, positive, below `next_column_id` |
| kind | `u8`: 1 unsigned, 2 signed, 3 bool, 4 f32, 5 f64, 6 bits, 7 text, 8 bytes |
| size | `u32`: unsigned width 1–64; signed width 2–64; bool 1; floats 32/64; bits width 1–65535; text/bytes maximum 1–16777216 bytes |
| flags | `u8`: bit 0 nullable, bit 1 REQUIRED, bit 2 default present, bit 3 DEFAULT COMMIT_TIME; nullable and REQUIRED cannot both be set |
| name | length `u8`, then 1–63 bytes matching `[a-z_][a-z0-9_]*`, unique in the schema |
| default, only with bit 2 | length `u32`, then bytes: fixed value takes `ceil(width/8)` with unused bits zero; text is UTF-8; variable defaults fit the declared maximum |

Bit 3 is valid only on a block column of kind unsigned, size 64, not nullable, with bit 2 and an 8-byte zero default; writes replace that zero with the commit time.
At least one column is fixed-width; the sum of fixed widths per block is at most 65535 bits.
Columns keep their IDs through renames and type changes; dropped IDs are not reused.
After the columns are exactly `schema_version - 1` history steps, oldest first; step `k` produced schema version `k + 1`.
A step is `change_count:u32` (1–2048), then each change's `kind:u8` (1 add, 2 drop, 3 rename, 4 type change, 6 attribute change), `position:u32`, and an encoded column.
Kind 5 is an other-domain marker containing only its kind byte.
Kinds 7 (add check) and 8 (drop check), block columns only, have `position:u32`, the index in the check list, and an encoded check instead of a column.
A check is `name_length:u8`, a name under the column-name rule, `expression_length:u32` (at most 16384) and the condition's UTF-8 text.
Both domains have the same revision; at every step exactly one domain changes columns and the other records that marker.

The column is the added/dropped column or the post-rename/post-conversion column; position identifies its slot in the applicable column list.
Rename appends `old_name_length:u8, old_name`; type change appends the previous encoded column and `conversion:u8` (0 exact, 1 clamp, 2 default, 3 truncate).
An attribute change, block columns only, appends the previous encoded column, which differs only in its flags and default.
Translating across it, a column that becomes nullable sets validity for every present block and stores empty text and bytes values as entries; one that stops being nullable drops validity and the entries of empty values.
Undoing steps reconstructs and validates every earlier schema used by stored chunks.
Undoing a rename also renames the column in the checks, so each version keeps the checks it had.
After the history, a schema whose current version has checks has `4:u8, check_count:u32` (1–64) and its checks, in order; without checks there is nothing.
An optional final 10-byte narrowing suffix is `1:u8, column_id:u32, target_kind:u8, target_size:u32`; without pending narrowing there is no suffix.
A DROP NULL check uses the same suffix with tag `2:u8` and the column's own kind and size; the column is nullable.
An ADD CHECK in progress is instead `3:u8` and an encoded check whose name no check of the table has.

While this suffix exists, writes to that column must fit both types, with tag 2 must not leave it NULL, and with tag 3 must leave no block for which the check is false; writer startup and RECOVER TABLE remove an interrupted suffix before opening the table.
Named migrations also record this suffix while they check stored values, and decide only if the table schema is unchanged since the check; redo does not depend on the suffix.

## Packed chunk state

For `B = chunk_width * chunk_height * chunk_depth` blocks, each fixed column contributes `ceil(B * width/8)` value bytes followed, when nullable, by `ceil(B/8)` validity bytes.
These column sections appear in schema order; their sum is `payload_bytes`, at most 64 MiB.
Value `i` occupies bits `[i*width, (i+1)*width)`, least-significant bit first; signed values use two's complement, floats their IEEE 754 bits, and bool/unsigned/bits their bit values.
Validity bit `i = 1` means a nullable value exists.

The separate presence bitmap takes `ceil(B/8)` bytes; bit `i = 1` means that block is explicitly present, including an explicitly written all-zero block.
The stored fixed state is payload followed by presence; variable values are separate.
Absent blocks have zero value and validity bits; NULL values have zero value bits; all padding bits are zero.
A local block index is `local_x + chunk_width * (local_y + chunk_height * local_z)`, with local coordinates obtained by floor modulo, including for negative coordinates.

Bit `n` is bit `n % 8` of byte `n / 8`.
The CQL wire form has a checked `CKCF` header and section directory; see [Protocol](PROTOCOL.md#chunk-form).
Chunk metadata is a separate checked row using stable IDs, null flags, lengths, and scalar bytes.
Its nondefault values make an otherwise empty chunk populated.

### Variable values (VARS)

VARS is a sequence of `column_id:u32, block_index:u32, byte_length:u32, value:byte_length` entries, strictly ordered by `(column_id, block_index)` with no duplicates.
IDs identify text/bytes columns in the applicable schema.
Block indexes are below `B`, presence must be set, lengths fit the column maximum, and text bytes must be UTF-8.
Missing entries mean NULL for nullable columns and empty for other variable columns; non-nullable empty values are omitted.

An entry consumes `12 + byte_length` bytes toward the table's VARS limit; the hard maximum is 64 MiB per chunk.
Block variable values and chunk-metadata variable values share this limit; fixed metadata and directories do not count toward it.
The same encoding is used in images, chunk wire forms, and VAR_REPLACE records.

## Checkpoint images (`.chk`)

An image has the following fields, a section directory, a header checksum, then section bodies:

| Order | Field |
|---|---|
| 1 | `CHKIMAGE` (8 bytes), format tag `2:u16`, section count `u16` (at most 64) |
| 2 | dimensions `u8`, three zero bytes, three feature sets (`u32` each), table StoreId (16 bytes) |
| 3 | each active chunk coordinate (`i64`), nonzero revision (`u64`), commit time in Unix ms (`u64`) |
| 4 | section directory, one 16-byte entry per section |
| 5 | header CRC32 over everything preceding it |
| 6 | section bodies, in directory order, filling the remainder exactly |

A directory entry is `type:u16, flags:u16, stored_size:u32, raw_size:u32, raw_crc32:u32`.
Only flag bit 0 is defined: the body uses zrle; an uncompressed body has equal stored/raw sizes.
Types are strictly ascending, with no duplicates:

<!-- Next free image section type is 6. -->

| Type | Section | Raw body |
|---|---|---|
| 1 | PAYLOAD, required | fixed payload of the stored schema |
| 2 | PRESENCE, required | `ceil(B/8)` bytes |
| 3 | VARS, when entries exist | nonempty VARS encoding, at most 64 MiB |
| 4 | SCHEMA | schema version `u64`, never compressed |
| 5 | CHUNK_COLUMNS | complete metadata row, required when the stored chunk schema is nonempty |

Absent SCHEMA means version 1; writers include it when the schema version exceeds 1.
A schema beyond the table's current version is damage; section sizes are checked against the stored schema and table geometry before translation.
Ordinary sections are bounded at 64 MiB; the metadata section additionally permits its checked scalar directory and fixed values.
Stored file bytes and total raw section bytes are each bounded at 256 MiB, before decompression or body allocation.
Unknown sections remain subject to explicit feature ownership and byte limits.

The header is `64 + 8 * dims + 16 * section_count` bytes, including its checksum.
Readers accept compressed and uncompressed bodies regardless of the current compression option; writers leave SCHEMA uncompressed.

### zrle

```text
codec_id:u8 = 1, uncompressed_size:u32, token...
token = 0:u8, run_length:ULEB128                  zero bytes
      | 1:u8, run_length:ULEB128, literal bytes   literal bytes
```

The expected raw size comes from the section's validated size; declared and produced sizes must match it exactly.
Truncated/oversized varints, unknown token kinds, truncated literal runs, and output overruns are invalid.
The section CRC checks the decompressed bytes.

## Delta logs (`.wal`)

A WAL begins with a `48 + 8 * dims` byte header.
It contains `CHKWALOG` (8 bytes), format tag `2:u16`, reserved zero `u16`, dimensions `u8`, three zero bytes, and three feature sets (`u32` each).
Then come table StoreId (16 bytes), each active chunk coordinate (`i64`), and CRC32 over all preceding header bytes.
The writer creates the header in one append; the body consists of mutation frames.
An eviction that flushes a batch through a temporary stream checks the close before completing the flush. If the write or close fails, the writer retains the batch and attempts to restore the previous WAL extent.

One frame represents a block mutation, a whole-chunk mutation, or one written chunk of a transaction.

### Frames and records

| Order | Field |
|---|---|
| 1 | `FRM2` (4 bytes) |
| 2 | revision `u64`, commit time in Unix ms `u64` |
| 3 | flags `u16`, TLV-area size `u16`, record count `u32` (positive), record-body size `u32` |
| 4 | TLV area: repeated `type:u16, length:u16, value:length` |
| 5 | header CRC32 over fields 2–4, excluding magic |
| 6 | records: repeated `type:u8, size:u32, body:size`, filling the declared record-body size |
| 7 | CRC32 over all bytes of the records |

Flags are normally zero; bit 0 denotes an empty-collection maintenance frame and requires the feed-slots feature; other bits are invalid.
TLVs fill their declared area exactly; each known type appears at most once:

<!-- Next free WAL TLV type is 7 (6 for WRITE_TAG). -->

| Type | TLV body |
|---|---|
| 1 TAG | nonempty opaque bytes |
| 2 SCHEMA | schema version `u64`; absent means version 1 |
| 3 USER | nonempty writer-identity bytes, requiring the feed-slots feature; absent for anonymous writes |
| 4 GROUP | reserved for commit groups: nonzero 16-byte group identity, `u64` member count, `u64` member ordinal. Serving replay refuses GROUP frames, including in a table with `commit_groups`. |
| 5 MESSAGE | channel length `u8` (1–63), the channel (`[a-z_][a-z0-9_.]*`), then 0–16384 message bytes, requiring the `messages` feature; never in a collection frame |
| 6 WRITE_TAG | 0–256 opaque bytes, requiring the `write_tags` feature in the table manifest; forbidden in a collection frame |

All TLVs including their four-byte headers must fit the 65535-byte area; TAG's usable size therefore depends on other metadata in the frame.
GROUP is exactly 32 bytes, its count is positive and its ordinal is below that count.
A commit's MESSAGE is on one frame only: a single-chunk write's frame, or a transaction's first frame in coordinate order; see [Messages](design/MESSAGES.md).
An unchanged write that publishes a message still logs a record, its unchanged presence or state, which replay applies without effect.
Replay validates MESSAGE with the frame and does not apply it to chunk state.
WRITE_TAG carries the client tag for the whole commit, separate from type 1 TAG. A present zero-length WRITE_TAG is an empty tag. Untagged commits omit the field and their frame encoding stays the same.
A tagged commit includes it on exactly one frame, the standalone write's frame or the transaction's first frame in coordinate order.
A WAL created before feature activation keeps its file header and can carry WRITE_TAG once the table manifest enables it.
Replay checks the TLV with the frame and leaves chunk state alone. Live feed and slot replay obtain the tag from the frame.
Collection frames have no TAG and zero spans for the full payload/presence.
They have an empty VAR_REPLACE when the schema has variable columns.
Archives apply them without an extra user change.

<!-- Next free WAL record type is 6. -->

| Type | Record body |
|---|---|
| 1 SPAN | `offset:u32` followed by at least one state byte |
| 2 VAR_PUT | one VARS entry |
| 3 VAR_DEL | `column_id:u32, block_index:u32` |
| 4 VAR_REPLACE | complete VARS encoding, possibly empty |
| 5 CHUNK_COLUMNS | complete checked metadata row, at most once per frame |

A SPAN is wholly within payload, wholly within presence, or covers the complete fixed state; full replacement uses separate payload and presence spans.
Variable records require variable columns; PUT/DEL keys are strictly increasing, or one REPLACE appears without PUT/DEL.
PUT overwrites a value, DEL removes it if present, and REPLACE replaces all variable values.
Every record, frame checksum, metadata field, and bound is validated before any part of that frame is applied.
A complete frame is bounded at 256 MiB before allocation.
Block and metadata changes within one frame share its producing identity and commit time.
Tables without chunk columns emit no metadata record.

Frame revisions strictly increase; times within a chunk/store instance do not decrease.
An already known producing revision must retain its exact original time, including a retained tombstone overlapped by a newer image.
Frames at or below an image's revision are validated and skipped, since their effects are already represented by the image.
Frames use their declared schema.
Replay translates forward between schema versions, then to the table’s current version.

Backward schema order or an unknown future version is damage.
Translation preserves presence, adds defaults/NULL/zero for added columns in present blocks, drops removed columns, and uses the history's conversion for changed types.
Clamp selects the nearest representable value; default uses DEFAULT, otherwise NULL or zero/empty; truncate retains leading bits/bytes and stops text at a UTF-8 boundary.
The final variable state must obey the VARS presence, type, ordering, UTF-8, and size rules.

### Live-WAL recovery

A writer replays a valid image, or an empty state when none exists, followed by committed frames from its live WAL.
A failed header is recoverable only with the interrupted-creation shape: an expected header prefix followed by zero bytes.
Feature-byte differences are ignored.
Incomplete CRC bytes are allowed after the first `44 + 8 * dims` header bytes, everything before the checksum, match.

Other invalid headers are damage; interrupted creation contributes no frames and can be removed.
A trailing incomplete or bad-checksum frame can be discarded if it has the shape of an interrupted append.
Ordinary replay treats an incomplete TLV header at the end as a crash tail. Binary TLV values can themselves contain checksum-valid frame headers.
For an incomplete TLV header, group discovery checks for a separate boundary by requiring a complete TLV prefix, the original header CRC under its corrected length, the body CRC and a checked header at the resulting frame end.
A checksum-valid malformed frame or evidence of later framing is damage and is not repaired.
Accepted frames are atomic even when their bodies are large; a discarded frame contributes no records.

Repair truncates to the accepted boundary and syncs it; when backup hard links pin the inode, destructive truncation uses a synced replacement inode.
Archived WALs are closed segments and require complete valid framing throughout; the live trailing-append policy does not apply to them.
Persisted revisions survive eviction and restart; a missing chunk artifact gets a fresh revision when loaded.
The store clock reserves ranges of 65536 tokens durably before issuing tokens and advances past any recovered revision at or above its ceiling.
When half a range is left below the ceiling, a separate thread writes the next ceiling with the same syncs; writers below the ceiling do not wait for it, and no token of the new range is issued before its write completes.
A writer that reaches the ceiling waits until a durable range has a token it can use.
If an extension stops before publishing a durable ceiling, a writer at the ceiling can write a fresh record while the store is still writable.
A failed sync of the live directory leaves the old in-memory ceiling in force and fences the table until recovery.
A crash during an extension leaves the previous or the new ceiling, both above every issued token, so a restart skips at most one and a half ranges.
When no further range fits below 2^64, every later write is refused with `chunk version clock exhausted` and the clock never wraps.

## Revision and snapshot bookkeeping

| File | Exact 16-byte encoding |
|---|---|
| `.chunkdb.initialized` | `CKID`, value `1:u64`, CRC32 over the first 12 bytes |
| `chunkdb.version` | `CKVR`, nonzero exclusive reserved ceiling `u64`, CRC32 over the first 12 bytes |
| `chunkdb.snapshot` | `CKSG`, generation `u64`, CRC32 over the first 12 bytes |

Clock reservations sync their complete record and directory entry before tokens are issued; first initialization publishes the clock before the initialized marker.
A valid initialized marker with missing, unreadable, or malformed clock is damage and refuses writer opening.
Offline, `chunkdb_admin rebuild-version-clock` replaces a missing or malformed clock and marker above every revision on disk; see [Rebuild a lost version clock](REBUILD_VERSION_CLOCK.md).
With both records missing, chunk artifacts or a capped or unavailable startup inventory prevent writer opening before it publishes any recovery records. `chunkdb_verify` uses the same bounded inventory to report an error in those cases.
Manifest-only and empty initialization remain valid; read-only inspection can still read retained committed versions without creating these records.

The checked snapshot record is a writer-session crash fence; a missing record is implicit stable zero.
A writer durably advances it to a new odd session before recovery and leaves it odd while open.
After coherent shutdown it syncs a new even close record and its directory entry.
Malformed checked records refuse opening; recovery advances the session instead of resetting it.

For a live writer, `chunkdb.snapshot.live` contains 32 bytes: `CKSL`, format `1:u32`, session `u64`, CRC32 over the first 16 bytes, zero `u32`, and an aligned native little-endian `u64` counter at offset 24.
The header is immutable during a session; the counter is outside its CRC.
Writer startup replaces this volatile file once; artifact guards update only its shared mapped counter, without file sync or rename.
Bit 0 is odd while publishing, bit 1 records a failed epoch, bits 2–17 count active guards, and bits 18–63 count completed epochs.
The last successful guard publishes a new even counter synchronously; failed epochs remain odd until recovery.
Lock-free aligned 64-bit mapped atomics are required; unsupported platforms are refused.

The optional `chunkdb.snapshot.changes` file accelerates read-only coordinate-index refresh without changing the durable storage format.
Its 32-byte header is `CKSC`, format `1:u32`, writer session `u64`, CRC32 over the first 16 bytes, zero `u32`, and an aligned native little-endian `u64` append cursor at offset 24.
The header is followed by 4096 ring entries, each containing four aligned native little-endian 64-bit words: signed chunk x, y, z and a kind (`1` for a coordinate, `0` for table-wide invalidation).
Writers serialize appends inside their odd snapshot bracket before changing artifacts; entries and cursor use mapped atomics, and the last guard's even publication orders their visibility with the artifacts.
The file is replaced at writer startup, is never a durable authority and is omitted from backups.
Readers require the same writer session, a retained interval of at most 4096 entries containing no invalidation, and equal-even observations around collection and publication; otherwise they perform full artifact admission.
An absent file means full admission, while a malformed present file fails validation.

A writer first takes an exclusive lock on `.chunkdb.lock/snapshot.owner`, which readers never open, so a second writer is refused.
It then tests `.chunkdb.lock/snapshot.writer` with a shared lock, refusing an exclusive holder, and waits for its exclusive lock, which it holds through shutdown.
Readers probe that file with a shared lock they drop at once, so a probe delays a starting writer; a writer still waiting after 5 seconds fails with an error naming a reader that holds its probe.
Read-only snapshots accept a live session only while this ownership exists and its checked live header matches.
They require equal session and even counter observations around the complete artifact collection; a restarted writer cannot reuse the previous session.
A read-only store keeps a loaded chunk while a later stable observation equals the one it was read at, and loads it again otherwise.
A dead writer's odd crash fence refuses read-only opening and reads while no writer holds the lease, even if cached mapped counter bytes are even.
A restarting writer takes the lease before it replaces `chunkdb.snapshot.live`; until then a reader can accept the dead session when its mapped counter is even, and reads the files as that writer left them.
Rollback intents bound readable WAL prefixes; exhausted concurrent-snapshot retries fail without modifying files.
Only volatile live metadata is rebuilt after a crash; actual data and WAL validation and durability are unchanged.
Closed tables keep the checked CKSG encoding.

## Coordinate index and tombstones

The table's `chunkdb.index` is a checked `CKII` inventory listing only shards with retained index decisions.
Its 60-byte fixed header is magic, format tag `4:u16`, dimensions `u8`, pending-compaction flag `u8`, table identity (16 bytes), deletion floor `u64`, operation-through bound `u64`, shard count `u64`, monotonic nonzero generation `u64`, and header CRC32.
Each sorted unique shard entry contains its active large coordinates (`i64` each), committed log bytes `u64`, replacement bytes `u64`, and a 32-byte SHA-256 replacement digest.
A final CRC32 covers the header and all entries; entry count and total length are checked before streaming them.
Replacement fields are nonzero only for a pending compaction decision.

Each listed `L_<coordinates>/chunkdb.index` starts with `CKIX`, format tag `1:u16`, dimensions `u8`, zero `u8`, table identity, active large coordinates, and CRC32.
Records contain total length `u32`, kind `u8` (1 live, 2 deleted, 3 forget), a three-byte little-endian count field, active chunk coordinates, producing revision `u64`, time `u64`, schema revision `u64`, and CRC32.
The version 1 record has a zero count field. A version 2 live record stores `2` in bits 21–23 and the present-block count in bits 0–20, bounded by the table's blocks per chunk.
The versions have the same length. Deleted and forget records retain their version 1 encoding and imply zero present blocks. The reader also accepts counted live records in shard logs from earlier development builds.
The inventory's committed boundary must cover a complete valid header and whole records; a shorter log or any invalid record inside that boundary is damage.
Only unpublished bytes beyond an admitted boundary may be removed during recovery.
`L_<coordinates>/C_<coordinates>.count` consists of one CKIX header and one version 2 live record. The header binds the table identity and shard. The record binds the chunk coordinate in the filename, producing revision, time, schema and count. Writer checkpoints publish this file independently of the shard log and table inventory.
If a checkpoint writes an image whose present-block count differs from the latest stored count for that chunk, it syncs the image and its directory first, then atomically replaces the count file with a synced file and syncs the directory before removing or archiving the WAL. With no saved count, the comparison starts at zero. A nonzero count can be saved at the same revision as a legacy live record that has no count.
Startup rebuilds the live counts from committed images and WAL. When a count file or the latest counted hint in a listed or adoptable shard log matches the recovered revision, startup checks the count and time against the recovered state. A count file ahead of the recovered state is excluded from the checkpoint baseline. The next image checkpoint rebuilds it from the chunk, or collection removes it. `chunkdb_verify` checks counted records in the admitted log extent, including superseded hints, against a matching-revision image or final replayed state when available. Count files carry no replay authority and backups omit them. Only names beginning with `C_` and ending in `.count` designate chunk count files inside a shard.

Collection syncs a deleted record and publishes its committed inventory boundary before removing an empty chunk's count file, image or WAL.
A legacy live record without a count can be followed by a deleted record at the same revision and time with a newer schema. The writer checks that the committed chunk is empty under the current schema before publishing this transition.
The tombstone retains its producing version, time, and schema without allocating a user revision.
A later committed write resurrects it; GET CHUNK otherwise synthesizes an empty current-schema form with that retained identity.
Recovery validates the complete inventory, logs, and pending intents before changing owned artifacts.

Compaction first durably checkpoints current artifact and cached states so their WALs no longer depend on an older empty baseline.
It syncs every replacement shard and its parent before publishing a pending inventory containing exact lengths and SHA-256 digests.
That decision raises the cumulative deletion floor before any retained deletion disappears.
Recovery accepts an installed shard only if its complete structure, length, and digest match; otherwise it installs the checked staged replacement.
The final synced inventory clears the decision before staging cleanup.
Pending compaction refuses read-only opening, and uncertain decided failures fence serving until recovery.

## Secondary indexes

Option 17 of `table.manifest` starts with an unsigned byte count from 1 to 16, then one definition per index.
A definition contains `id:u32`, `column_id:u32`, a `name_length:u8` and that many ASCII name bytes.
The id is in 1 through 16. Names match `[a-z_][a-z0-9_]*` and have at most 63 bytes. Both ids and names are unique within the table.
The column id names a fixed-width block column with an index key at most 256 bytes.
ENABLE FEATURE 'secondary_indexes' records incompatibility bit `0x1000` in the root manifest. The option and the same bit appear together in a table manifest and are removed there when its last index is dropped. Chunk-image and WAL headers omit the bit.
The 28-byte ownership record contains `CKXO`, the 16-byte epoch, the index id as a little-endian `u32`, and CRC32 over the first 24 bytes. The writer syncs it in a private directory before atomically publishing the numeric index slot.
DROP INDEX syncs removal of the definition before renaming the owned slot to a private directory. Both normal cleanup and startup sync the parent before erasing a retired directory's contents or owner. Private directories use `.chunkdb-index-<epoch hex>-<id>-creating` and `.chunkdb-index-<epoch hex>-<id>-removing`. Writer startup resumes creation for defined indexes and retires unlisted slots with matching ownership.
The default location is `indexes/<id>`. If a defined index's location exists but cannot prove ownership, the writer preserves it and records a new location before creating a replacement. The 44-byte file `indexes/.chunkdb-index-<epoch hex>-<id>-location` contains `CKXL`, the 16-byte table epoch, the slot id as a little-endian `u32`, a nonzero 16-byte location id, and CRC32 over the first 40 bytes. The location id selects `indexes/.chunkdb-index-<epoch hex>-<id>-replacement-<location hex>`. A record pointing to an absent directory is usable and can be followed by a rebuild. DROP retires the selected owned directory and leaves the mapping available for reuse of its slot.
An oversized mutation can create `spill-<generation>-<sequence>` files and an unlisted `run-<generation>` in the owned directory. The spill files are private sort input. Only the runs listed in the index manifest are loaded on restart. Writer recovery removes the spill files and unlisted runs, retaining the run generation floor.
Secondary index run generations are positive decimal values written without signs, whitespace or leading zeroes. Only canonical run names reserve generations.

The [secondary index component](design/INDEXES.md) uses the recovered chunk coordinates and stored revisions to refresh stale chunk entries, and rebuilds from recovered images and WAL when its files cannot be trusted.
Integers are little-endian; coordinates are the table's active axes as two's-complement u64 values.

| File | Encoding |
| --- | --- |
| `manifest` | `CKXM`, version `1:u16`, reserved zero `u16`, table epoch (16 bytes), dims `u8`, state `u8` (1 building, 2 ready), reserved zero `u16`, index id `u32`, column id `u32`, prefix `u32`, schema version `u64`, generation `u64`, run count `u32` (at most 8), per run newest first its generation `u64`, bytes `u64` and SHA-256 (32 bytes), CRC32 over everything before it |
| `run-<generation>` header | `CKXR`, version `1:u16`, reserved zero `u16`, table epoch, dims `u8`, reserved zero `u8` and `u16`, index id, column id and prefix `u32`, schema version `u64`, generation `u64`, chunk count `u64`, CRC32 of the 64 bytes before it |
| chunk table | per chunk in ascending coordinates: coordinates, raw producing revision `u64` (0 for no known state), entry count `u32`; CRC32 of the table |
| entry blocks | per block: entry count `u32`, body bytes `u32`, body, CRC32 of the block before it; at most 512 entries or about 64 KiB each |
| entry | key length `u16`, key, coordinates, block index `u32`, removal revision `u64` (0 for a current entry); entries ascend by key bytes, coordinates and block index |
| block index | block count `u32`, per block its file offset `u64`, reserved zero `u32` and first entry, CRC32 |
| footer | chunk table, entry blocks and block index offsets `u64`, entry count `u64`, block count `u32`, `CKXE`, CRC32 of the 40 bytes before it |

A manifest larger than 448 bytes or whose epoch, dims, index id, column id or prefix differ from the table's, an index still building, or a listed run whose size, SHA-256, header, footer or chunk table does not check is rebuilt; the recorded schema version does not decide this.
The verifier checks each run’s block checksums, block index and order. It requires persisted coverage at or above the revision of each checkpoint image and each retained deletion boundary. It compares ordered entry digests at matching recovered revisions and validates WAL-only state by replay.
A run is written under a temporary name, synced, renamed and its directory synced before the manifest that lists it replaces the previous one the same way.
On writer open, the manifest records any higher generation found in an unlisted run before that run is removed.
A read-only table open loads the definitions without changing index files. The verifier opens validated runs read-only.
A run can hold entries with the same key, coordinates and block if their removal revisions differ.
A flush that would make more than 8 runs merges instead; flushes and merges drop entries removed at or before the oldest open snapshot's revision.

## Conditional and transaction intents

Intents live under `.chunkdb.intents/`; their publication and removal are file/directory synced in every durability mode.
A conditional intent is named from its canonical WAL path relative to the table, with `/` replaced by `__`, plus `.rollback`. For example, `L_0_0__C_0_0.wal.rollback` names the WAL at `L_0_0/C_0_0.wal`.
Recovery, offline verification and feed archive scans require the table's coordinate dimensions, canonical signed decimal coordinates, and the large-chunk directory that owns those coordinates.
Its exact 16-byte record is `CKRB` (rollback) or `CKRC` (committed), pre-command WAL byte length `u64`, then CRC32 over the first 12 bytes. Recovery, conditional writes, read-only chunk snapshots, and disk-scanning feed replay use a bounded read and check that the record is exactly 16 bytes.
A transaction intent is `txn-<canonical nonzero decimal revision>.rollback` and has `40 + (8 * dims + 8) * count` bytes:

1. `CKTI`, format `u16` equal to 2, state `u8` (0 rollback, 1 committed), and table dimension count `u8`.
2. Table identity (16 bytes), transaction revision `u64`, and nonzero written-chunk count `u32`, admitted against the exact dimensional record extent during recovery.
3. Per chunk in strictly increasing coordinate order: each active coordinate `i64`, then pre-commit WAL byte length `u64`; zero means no preceding WAL.
4. CRC32 over all preceding bytes.

Before mutation, writers establish a durable baseline and publish the rollback intent.
If repair or a required sync of an earlier WAL batch fails while establishing that baseline, the command writes no new intent or frames and the table stays fenced until recovery.
If publication of a conditional rollback intent fails and durable cleanup cannot be confirmed, the writer fences the chunk under its lock. Recovery may still truncate the WAL to the intent's boundary.
Atomic synced replacement with a committed intent commits the operation.
Transactions always sync the new WAL frames before that replacement. Conditional chunk writes do so in synced modes.
A relaxed conditional chunk write may still hold the new frame in the WAL batch.
`SET CHUNK ... BLOCKS` uses this conditional intent path with IF and the ordinary WAL path without IF.
A changing block batch writes one existing-format WAL frame. The conditional frame contains the full payload and presence spans. An ordinary frame includes the spans that changed, or both on the first write.
Either path includes a variable-value replacement record when those values change and the message TLV when the batch publishes one.
If a transaction's committed intent is visible but its directory sync remains unconfirmed, the writer retains the intent and fences its changed chunks before giving up their locks. Recovery may still see the prior rollback intent.
Every changed transaction chunk uses the same revision and commit time.
The transaction's authorized snapshot vector, bookkeeping and chunk read dependencies are held in memory. When a transaction reads other tables and writes one, the intent and its WAL frames belong to the written table and contain only its written chunks.
For rebased block writes, existing SPAN, VAR_PUT and VAR_DEL records describe the changes from the locked current chunk. First-write chunk columns use the existing chunk-column record.
Read-only transactions use retained in-memory chunk states and create no transaction intent.
Recovery validates all transaction intents and each rollback member's complete retained prefix before changing any WAL.
Recovery counts are independent of current statement limits, and streamed shape, table context, coordinate order and CRC admission precedes complete-record allocation.
Overlapping rollback decisions for one coordinate must agree on the committed cut. A nonzero cut must end at the end of the WAL header or a complete valid frame. Writer recovery checks cuts before mutation, and disk-scanning feed replay checks every cut before returning any revisions.
It resolves conditional intents first, then transaction intents.

Rollback truncates or removes each WAL to its recorded boundary. A missing or shorter nonzero prefix is damage.
For a zero cut, recovery syncs the WAL directory if it exists before clearing the intent, including when a previous attempt already unlinked the WAL.
For a zero-cut conditional intent whose WAL directory is absent, the writer syncs that directory's parent before clearing the intent.
If the live WAL also has an archived name, recovery and disk-scanning feed replay refuse an archived extent past the rollback cut, including a zero cut.
Committed intents preserve WAL effects, including WALs subsequently checkpointed away; removal and directory sync finish recovery idempotently.
Failure repairing an uncommitted operation fences the affected store until recovery; post-commit cleanup does not turn a committed operation into a rejected one.

## Commit group owner

The owner root is the data directory, or the root of a standalone store; creation, `ENABLE FEATURE 'commit_groups'` and restore write its canonical root, and every owner stays INACTIVE in this build.
The object and journal directories are written only by internal code and tests: no server or tool path publishes an ACTIVE root or appends a journal.
`chunkdb.groups.owner` is the 512-byte [CKGO root](design/COMMIT_GROUP_OWNER_FORMAT.md); the only canonical form this build writes is the generation-one INACTIVE root, published from an exclusive `.owner-root-<32 hex>` temporary without replacement.
An existing root, or one that arrives during that publication, is admitted only by comparing its exact bytes with that root, and is then synced with the root directory.
`chunkdb.groups.objects/` holds a `.scope` marker and digest-named immutable objects: roots, pages, 128-byte `CKGC` journal inventories and `CKID` ID inventories of at least 164 bytes, in their [native encodings](design/COMMIT_GROUP_FORMAT.md#journal-header-and-certified-inventory).
`chunkdb.groups.journal/<32 hex journal id>-<16 hex generation>` is one journal generation: a 64-byte `CKGJ` header followed by `CKGR` records, named from the admitted journal context.
Each temporary is synced before its no-replace publication, the published name is reopened and checked against the temporary's native object and exact bytes, and the file and then its directory are synced; a name is durable only after that directory sync.
Every byte at or below an inventory's certified cut must match its digest and last record; any failure there is damage.
Above the cut, a final record whose header or final checksum fails, or that extends past the end, is an interrupted append only when no later checksum-valid record header follows, as for live WALs.
That rule shares the live-WAL limit: a crash that loses an earlier unsynced record while a later one survives is refused, not repaired.
A checksum-valid record with an invalid structure, a seal record, conflicting decisions and a receipt without its matching decision are damage.
No path truncates a journal tail in this build.
The internal coordinator can stage a generation-two ACTIVE root object that names an empty journal generation, but it never replaces the canonical INACTIVE root.
Internal discovery checks the managed live WAL namespace and streams complete GROUP frames from each pinned generation. A companion check binds each discovered frame to its exact changed member in a checked decision. Ordinary WAL replay still refuses those frames. [Group recovery design](design/COMMIT_GROUP_RECOVERY.md#first-use-and-complete-discovery).
Details are in [artifact I/O](design/COMMIT_OWNER_ARTIFACT_IO.md).

## Feed slots and archives

WATCH REPLICATION uses a separate in-memory history under the ordinary feed's memory budget, with the existing WAL captures, schema history and coordinate-index decisions.
Starting capture on a table with existing history, collection and compaction use the existing version clock for live resume positions. The coordinate index still stores the collecting chunk's producing revision and time and the existing deletion floor.
The replication stream adds no on-disk records or flags, and slot archives contain the existing ordinary feed history.
An offline backup or WAL archive restore removes the follower marker and assigns a new table epoch, with lineage identifying the source epoch and restore cut.

The CREATE SLOT and DROP SLOT epoch guard uses the existing 16-byte table epoch. Slot records have no per-creation receipt.

`chunkdb.slots` is at most 1 MiB, atomically replaced and file/directory synced in every durability mode:

1. `CKSL`, format tag `4:u16`, dimensions `u8`, header flags `u8`, table epoch (16 bytes).
2. Durable watermark `u64`, slot count `u32` (at most 1024).
3. Per slot, in order:
   - Name length `u8` (1 to 63), slot flags `u8`, projection count `u16` (0 to 1024), written revision `u64`, and name bytes.
   - If the slot's area flag is set, area count `u8` (1 to 64) when header flag `0x2` is set, followed by the areas (one area when the count is omitted), with each coordinate an `i64`.
   - Projection IDs (`u32` each), using the count in the slot prefix.
   - If header flag `0x8` is set, a channel list.
   - If the slot's owner flag is set, owner length `u8` (1 to 63) and owner bytes.
   - If header flag `0x4` is set, partition count `u16` (1 to 256), followed for counts of 2 or more by each partition's position `u64` and flags `u8`, in partition number order.
4. CRC32 over all preceding bytes.

Slot flags are `0x1` lost, `0x2` area, `0x4` projection, `0x8` NO BEFORE, `0x10` CHUNKS, `0x20` lost by a dropped projected column, `0x40` owner, and `0x80` resync, set by a restore, SWAP TABLES, or quarantine and never with `0x1`; the projection count is nonzero exactly with `0x4`.

<!-- Next free slot header flag is 0x10 (0x8 for watch_channel). -->

Header flag `0x1` is the filter format; it permits the filter flags `0x2` through `0x20`, requires `slot_filters`, and stays set once written.
Header flag `0x2` requires `0x1`; a writer sets it only when a slot has several areas.
Header flag `0x4` is the partition format; it requires `slot_partitions` and stays set once written.
Header flag `0x8` adds a channel list to every slot and requires `0x1`. It is set when at least one slot has a channel filter.
The list has a count `u8` (0 to 64, zero for a slot without CHANNEL) followed by that many entries, each a length `u8` (1 to 63) and a channel name matching `[a-z_][a-z0-9_.]*`. Names are distinct and in lexical order.
With header flag `0x8` clear, every slot accepts all channels and no channel list bytes are stored.
When these flags are combined, the partition section still follows the owner at the end of every slot.
A partition count of 1 stores no positions in the partition section; partition flag `0x1` is resync and the other bits are zero.
CREATE SLOT refuses, with OUT_OF_RANGE, a slot that would take the file past 1024 slots or 1 MiB.
Slot creation counts 64 bytes of owner space for every ownerless record, including the new one. The reservation covers the owner length byte and a 63-byte user name and occupies no bytes in the file until binding.
Admission also counts the channel lists, including the zero count for any slot without CHANNEL when the file uses header flag `0x8`.
A first authenticated attach to an older file returns OUT_OF_RANGE if its owner would exceed 1 MiB. The slot remains unowned.
A partitioned slot's written revision is the lowest partition position and its resync flag is set exactly when a partition's is; every position is at or below the watermark.
Member names, assignments, ACK generations and timeout reservations are process-local. A handoff uses the partition positions and flags in this record. Reopening starts with an empty group, fresh generation tokens, and the saved partition positions.
Chunk `(x, y, z)` (z is 0 in a two-dimensional table) is in partition `h % count`, where `h = m(m(m(x) ^ y) ^ z)` over the coordinates as `u64`, and `m(v)` is the SplitMix64 step: `v += 0x9e3779b97f4a7c15`, `v = (v ^ (v >> 30)) * 0xbf58476d1ce4e5b9`, `v = (v ^ (v >> 27)) * 0x94d049bb133111eb`, `v ^ (v >> 31)`, modulo 2^64.
The owner flag needs no header flag or feature bit.
The dimensions byte is 2 or 3 and must match the owning table.
An absent slot file starts with no slots. A symlink or reparse point at that name is rejected, including a dangling link.
Each area stores the first active signed coordinates followed by the last active coordinates (x, y and, in a three-dimensional table, z); endpoints must be ordered, and a slot's areas are distinct and ordered by their first and then their last coordinates, x before y before z.
Readers refuse other format tags and any header flags they do not recognize. Writers use tag 4.

Names are unique, 1–63 bytes matching `[a-z_][a-z0-9_]*`; every written revision is at or below the watermark, and epoch matches the table StoreId.
Owners are user names with the same rule. A slot without an owner records the user of its first authenticated attachment before the watch starts.
Live watch attachments and takeover reservations are held in memory.
Lost records remain visible with their loss flag; advancing/watching a lost slot refuses it, and explicit DROP removes it.
The first slot activation quiesces writers/maintenance/eviction and checkpoints preceding WALs before selecting a durable frontier.
Checkpoint archives use `.chunkdb.feed/C_<cx>_<cy>.<first>.chk` for the hard-linked old base image, when one existed, and `C_<cx>_<cy>.<first>-<last>.wal` for a closed WAL range.
Three-dimensional archive stems include the z coordinate. The first and last revisions are nonzero decimal integers without leading zeroes, and the last is at least the first.
Startup, replay, retention, and verification use the same WAL filename grammar. They ignore `.wal` entries without a `C_` prefix and refuse malformed names with that prefix.
Each WAL range retains a checked `C_<coordinates>.<first>.base` descriptor with magic `CKFB`, format tag `2:u16`, dimensions `u8`, base kind `u8`, table epoch, active chunk coordinates, first revision, base revision, base time, base schema, image length, image SHA-256, and final CRC32.
Its base kind is 0 never written, 1 image, or 2 retained empty; the base revision is strictly below the first segment revision.
Image bases require matching complete image identity, byte length, and digest; nonimage bases have zero image fields.
The descriptor and any pinned image are durable before live prerequisites are removed.

The base and its directory are durable before publishing the new live image; archival WAL rename syncs both archive and live directories.
Recovery distinguishes an archived base from the newer live image and removes a live name aliasing an archived inode; independent overlapping live/archive ranges are damage.
Retention preserves segments needed by persisted active-slot positions and pinned readers, including pending bases for live WALs.
Active readers keep live rollover archival even if the last slot is dropped.

Live-history readers capture completed byte boundaries and read only the prefix at or below the persisted frontier; a shortened accepted prefix is damage.

## WAL archive

With `--archive-dir` or `--archive-command`, `data_dir/.chunkdb.archive/` holds the files waiting to be shipped, the chain file, the time floor and the last published catalog snapshot. See the [design](design/WAL_ARCHIVE.md).
Each pass hard-links every sealed segment of `.chunkdb.feed/`, its `.base` descriptor and its pinned `.chk` image if the descriptor requires one into `table.<epoch hex32>/`. It checks the required files and syncs the links before slot retention may remove the `.chunkdb.feed/` names.
A changed table manifest is staged there as `table.<schema version>.<SHA-256>.manifest`; a changed users file and migrations ledger are staged in `directory.<data-directory id hex32>/` as `users.<SHA-256>` and `migrations.<SHA-256>`, with each digest encoded as 64 lowercase hex digits.
Archive files keep the same relative names and are written once: `--archive-dir` copies to `.<name>.copy`, syncs it, renames it without replacing and syncs the directory.
An existing file counts as shipped after a byte-for-byte comparison and a sync of the file and its directory.

After shipping a pass's files, the pass writes its seal record `directory.<id>/seal.<capture Unix ms, 20 digits>` to staging with file and directory sync, ships it, atomically replaces `chain`, and then removes the staged record and the staged files it lists.
A writer start with archiving first ships a staged record again, points `chain` at it and removes it; a writer start without archiving removes `.chunkdb.archive/` before tables open.
Offline quarantine durably removes `.chunkdb.archive/` before removing live chunk files.
A start also removes staged entries it does not recognize and names starting with `.` or containing `.tmp.`.

A seal record:

1. `CKAS`, format `5:u16`, zero `u16`, data-directory id (16 bytes), capture time in Unix ms `u64`, predecessor's capture time `u64` (zero at a chain start, else below the capture time), and nonzero chain ID (16 bytes).
2. Users file name and ledger file name, each length `u8` and name, empty when absent; table count `u32`.
3. Per table: state `u8` (`0` unsealed, `1` sealed, `2` busy, `3` fenced, `4` detached), flags `u8` (`0x1` position present), name length `u8` and name (empty for detached files), epoch (16 bytes), revision `u64` and time bound in Unix ms `u64` (both zero without `0x1`), schema version `u64`, manifest name length `u8` and name, fence reason length `u8` and text, file count `u32`, the file entries, then the retained deletion floor `u64`. A newly sealed table records its current floor. Other entries write zero.
4. Per file: name length `u16` and name, length `u64`, CRC32 of the whole file `u32`, then SHA-256 of the whole file (32 bytes).
5. The publisher records a 32-byte SHA-256 coverage digest over the preceding bytes, followed by a CRC32 over the record including the coverage digest. The coverage digest commits each file inventory to this seal and its predecessor. A reader checks both values.

A table name and a known epoch each appear at most once; after a failed rename, a second fenced name for the same epoch carries no epoch, position or file list.
Metadata names use their exact writer spelling and bind to the file bytes by SHA-256. A table inventory accepts canonical WAL segment names, base descriptor names, pinned image names (`C_<coordinates>.<first>.chk`) and content-named table manifests. An image base of a segment used for restore must match its descriptor's identity, length and SHA-256.
The fence reason is present only for fenced tables and may not contain NUL, CR or LF; an unknown epoch is all zero and is allowed only for a fenced name with no manifest or files.
A missing manifest has schema version zero and no position; a sealed table always has a position, while an unsealed, busy or fenced table may carry its last published position and the manifest for that position.
A sealed table's revision S means every frame at or below it is in a segment listed by this record or an earlier one of its chain. Retention can also re-list an older segment in a later record.
Format 5 uses the same layout as 4 and gives a positive time bound B in a sealed entry its certified meaning. Every later frame of that table has a commit time at or above B. Zero means the seal carries revision coverage only. Followers always use zero. Format-3 and format-4 time bounds are insufficient for timestamp restore.
`chain` starts with `CKAC`, format `u16`, zero `u16`, data-directory id, and the last published record's nonzero capture time `u64`. Format 1 ends with CRC32 over the first 32 bytes. Format 2 is 44 bytes and inserts the nonzero published time floor `u64` before the CRC32. The checksum covers every preceding byte. The writer uses format 2 when publishing a format-5 seal.
`session` binds the chain ID (16 bytes) to the ASCII `destination.<SHA-256>` name of the canonical destination path or exact shell command with its mode, followed by the number of destination parent directory syncs as `u32`, the four bytes `CKA4`, and a CRC32 over the preceding bytes. Format-3 writers use the same record without `CKA4`. A writer upgrades that record durably before starting the covered-seal publisher.
`retention` is a local CKBP version 1 record. Its paths name seals, segments, descriptors and pinned images awaiting removal in the bound destination. It records no tables and stores zero lengths and checksums.
`time-floor` is local to the chain. Its 16 bytes are `CKVR`, a nonzero Unix millisecond floor `u64`, and a CRC32 `u32` over the first 12 bytes. The writer syncs the floor before staging any seal that relies on it. A continuing time archive refuses startup if the file is missing or damaged, or if the floor is below the published chain floor or a staged seal's bound.
Starting with archiving enables directory incompatibility bit `0x800` (`wal_archive`). `ENABLE FEATURE 'wal_archive_time'` sets directory bit `0x4000`. A subsequent start with archiving uses time certificates. Both bits remain set when the current chain ends.
`last` is a local format-3 seal record with the file lists and detached entries omitted. Format 3 omits file digests, deletion floors and the seal coverage digest. The original format-3 archiver did not ship pinned images. Exact-seal restore accepts format 3 using its file CRCs and replay boundaries. Revision restore requires format 4 or newer, and time restore requires format 5, starting at the backup anchor. Revision and time selection also check the subsequent seal records of that chain.

Retention takes k, the newest record captured before now minus `--archive-retention-ms`, and considers older records oldest first.
If an older segment still needs protection for an unavailable table or an epoch present only in the newest catalog, the new record re-lists its segment, descriptor and pinned image when listed before the older record can be pruned.
If those files were listed by a format-3 seal, retention keeps that seal and its successor chain while it still needs to preserve the files.
For a table sealed both at k and now, an older record containing a segment above k's seal point still holds the pruning boundary.
Retention durably removes pruned records before removing segments, descriptors and pinned images listed by no kept record. Manifests, users and ledger files stay.

## Users

`data_dir/chunkdb.users` is atomically replaced with file and directory sync:

1. `CKDU`, version `3:u32`, server secret (32 bytes), user count `u32`.
2. Each user stores these fields in order:

- Name length `u16` and name.
- Flags `u8`, with bit 0 representing MANAGES USERS, bit 1 REQUIRE CHANNEL BINDING, bit 2 MONITOR, bit 3 BACKUP and bit 4 REPLICATION.
- SCRAM iterations `u32` (4096 to 1000000), salt length `u16` (16 to 256), and salt.
- Stored key (32 bytes) and server key (32 bytes).
- Added verifier count `u8` (0 or 1), then the stored key and server key of each added verifier; it shares the salt and iterations above.
- Grant count `u32`.
3. Per grant: table-name length `u16` and name, right `u8` (1 READ, 2 WRITE, 3 ADMIN); `*` names all tables, and a name ending in `*` after a prefix names every table starting with that prefix.
4. After each user's grants: `max_connections:u64`, `statements_per_sec:u64`, little-endian. Zero disables a limit; the rate is at most 65536.
5. CRC32 over all preceding bytes, including the limits.

The file is at most 64 MiB: the writer refuses a larger one, and readers check the file size before they read it.

Before serialization or file replacement, the writer checks u16 name widths, salt lengths, u32 user/grant counts, SCRAM iterations (4096–1000000), known rights, the rate limit, and an added verifier with another salt or iteration count than the user's verifier, or with its keys. Invalid input leaves the existing file and directory metadata unchanged and does not create a new store.
Writer serialization orders users by name, then table grants by name, then prefix grants by prefix; decoding refuses duplicate users/grants/verifiers, more than one added verifier, unknown flags/rights/version, bad checksum, truncation, or trailing bytes.
Version 2 files have no added verifier count, flag bits 2..4 or prefix grants: they are read as users with one verifier, decoding refuses those bits and prefix grants in them, and the next change writes version 3.
The writer refuses a salt outside that range or a name over 65535 bytes instead of shortening it; decoding also refuses user and table names that CREATE USER and GRANT refuse.
Password verifiers contain no plaintext password; the secret derives unknown-user salts used by authentication.
Users files before version 2 are refused with a recreate error before permissions or bookkeeping change; they are not migrated.
The file is admitted independently of the catalog manifest, including standalone users stores.

## Named migrations

`data_dir/chunkdb.migrations` is a completed ledger bound to the data-directory identity, at most 16 MiB and 16384 records:

1. `CKML`, version `1:u16`, reserved zero `u16`, data-directory ID (16 bytes), record count `u32`.
2. Each record: name length `u32` and name, applied Unix milliseconds `u64`, user length `u32` and user, statement length `u32` and statement.
3. CRC32 over all preceding bytes.

Names are unique identifiers matching `[a-z_][a-z0-9_]*`, 1–63 bytes; users are empty for auth none or valid user names of at most 63 bytes.
Times are positive and fit a signed protocol integer; record order is append order regardless of clock changes.
Statements are nonempty UTF-8, at most 65536 bytes, without CR/LF/NUL; completed-ledger decoding validates bytes without reparsing them as current CQL.
MIGRATE preserves keyword case and interior whitespace after trimming its separator and trailing spaces/tabs, and requires one supported schema statement without parameter frames, or 2 to 64 of them separated by `;`, which are one migration and one record.
SHOW MIGRATIONS derives the ordered step text from the recorded statement and reports `outcome` as `applied` for each completed record. A skipped retry does not write a record or update the original one.

`data_dir/chunkdb.migration.pending` stores the version-1 durable redo decision, at most 165 MiB:

1. `CKMJ`, version `1:u16`, reserved zero `u16`, data-directory ID (16 bytes), one record encoded as above.
2. Directory action `u8` (0 none, 1 create, 2 drop), table length `u32` and name, table StoreId (16 bytes), operation-name length `u32` and name.
3. Participant count `u32` (1–4); per participant: relative-path length `u32` and path, before-image-present `u8` (0/1), optional before-image length `u32` and bytes, after-image length `u32` and bytes.
4. CRC32 over all preceding bytes.

Each image has its native format limit: 64 MiB for users, 16 MiB for the ledger, 1 MiB each for table manifests and slot records, 64 KiB for the data-directory manifest, and 64 bytes for the initial empty coordinate inventory.
Each image must validate as its native format with the expected identities. Symlinks and Windows reparse points below the data directory are refused.
The ledger participant is last and must equal the previous ledger plus exactly the journal's record.
Required participants depend on the operation:

- CREATE/ALTER: table manifest.
- DROP: root manifest, plus users when that file exists.
- GRANT/REVOKE: users.
- CREATE SLOT: table manifest and slots.
- DROP SLOT: slots.
- Several steps: a manifest for ALTER TABLE, slot records and the table manifest for slot changes, users for GRANT or REVOKE, and a manifest and index for table creation.
- A manifest or slot records file can be omitted when every conditional step that could change it is a no-op; recovery checks those conditions against the unchanged state on disk.

Every operation includes the ledger and rejects unrelated participants. A journal binds at most one table epoch and carries metadata images only. Each unit names one table or one grant target.
CREATE prepares its exact manifest under `.chunkdb.staging/<table>.<16 lowercase hex digits>/`; DROP uses the corresponding `.chunkdb.dropped/` operation name.
Synced atomic journal publication decides the migration.
Completion publishes DROP’s version floor first, applies any directory move, replaces metadata, publishes the ledger, then removes/syncs the journal.

Users involved in DROP/GRANT/REVOKE remain serialized through publication; target table leases and slot publishers are drained before preparation.
After a decided error, the catalog refuses commands, RECOVER TABLE included, until restart.
Unfinished completion retains its journal; failure reopening after completion may leave only the durable ledger.
Writer recovery validates every participant before changing any.

Current bytes must equal before or after bytes, and prepared CREATE must match its image.
A directory move must have exactly one expected identity at its two names.

DROP TABLE and ALTER TABLE ... RENAME TO outside MIGRATE use format version 2 for the grant change, written only when the users file holds grants the change alters:

1. `CKMJ`, version `2:u16`, reserved zero `u16`, data-directory ID (16 bytes); no record.
2. Directory action `u8` (2 drop, 3 rename), table length `u32` and name, table StoreId (16 bytes), operation-name length `u32` and name: `<table>.<16 lowercase hex digits>` under `.chunkdb.dropped/` for a drop, the new table name for a rename.
3. Participant count `u32` (0 or 1): only `chunkdb.users`, with its before-image, encoded as in version 1 with each image bounded by the users-file limit of 64 MiB.
4. CRC32 over all preceding bytes.

It needs no `migrations` feature and has no ledger. A build that reads only version 1 refuses it and does not open the directory.
The maximum version-2 record size is twice the users-file limit plus the maximum encoded record metadata, including the checksum.
Readers check the version-specific file bound and reject image lengths that exceed the users-file limit or the remaining record bytes before allocating an image.
The journal is synced before the directory move, and the move, not the journal, commits the operation; the table directory and the moved name must hold exactly one table of the journal's identity.
That table's manifest must also match the data directory's commit-owner scope.
After the move and its directory sync, the server publishes the grants to any live users registry, writes the users file and removes the journal.
If the move was refused, the server removes the journal.
A failure to remove the journal, an indeterminate move or a failure to complete the grants after the move fences the catalog until restart.
Writer recovery removes a version-2 journal whose `tables/<table>` still holds the journal's table identity.
If the moved name holds the journal's table identity, recovery syncs the affected parent directories before it publishes grants and removes the journal.
This also applies when a table of another identity has the old name, and completes before interrupted drops are removed.
Recovery redoes exact images rather than executing statement text; read-only and multi-process opening refuse pending recovery.
Malformed, foreign, or inconsistent journal state refuses opening without partial completion.

## Online backup records

Completed copies use the same metadata/image/WAL formats and add `chunkdb.backup`:

1. `CKBP`, version `u16` (1 for the base format, 2 with skipped chunks, 3 with an archive anchor, 4 with an archive anchor and capture-through time), reserved zero `u16`, creation Unix milliseconds `u64`, table count `u32`.
2. Each table: name length `u32` and name, epoch (16 bytes), completed revision cut `u64`.
3. File count `u32`; each file: relative-path length `u32` and path, length `u64`, CRC32 `u32`.
4. Versions 2 through 4: skipped-chunk count `u32` (positive in version 2); each chunk: table-name length `u32` and name, dimensions `u8` (2 or 3), each active coordinate `i64`, and the `chunkdb_verify` code as length `u32` and text.
5. Versions 3 and 4: nonzero archive chain ID (16 bytes) and nonzero anchor seal capture time `u64`. In version 4 the anchor is followed by the capture-through time `u64` in Unix milliseconds, nonzero and at least as high as the creation time and seal capture time.
6. CRC32 over all preceding bytes.

BACKUP TO ... SKIP DAMAGED leaves out a chunk whose pinned image or WAL fails the `chunkdb_verify` checks: the inventory lists neither file, and the record names the chunk once.
A table, coordinates and dimension count must be valid and unique; the coordinate index keeps its records for the chunk.
A backup without skipped chunks or an archive anchor keeps version 1.
Readers refuse versions they do not support.

The record is at most 1 GiB: the writer refuses a larger one, and readers check the file size before they read it.
New multi-table captures sample all table revisions at one common cut. Every backup record version uses the same field for each table's revision. Readers still accept earlier backups whose tables were captured separately.

Inventory paths use canonical `/` separators; absolute roots, drive names, backslashes, NUL, empty components, `.` and `..` are invalid before path conversion/access.
Backup file reads pin regular files and refuse symlink or reparse-point leaves. Hard-linked staging files remain valid inputs.
RESTORE TABLE opens each copied source file relative to its pinned directory and checks the inventoried length and CRC on that handle.
The inventory includes root metadata, users/ledger when present, table definitions/history, and clocks above cuts.
It also includes initialized markers, stable snapshot generations, slots, images, and bounded WAL copies.
It excludes archives and recovery intents.

Named migration publication and backup metadata capture exclude each other, keeping ledger, schemas and grants coherent; the metadata hold ends before bulk file copying.
Backup waits for an active migration to release metadata admission, then captures its completed outcome.
A fenced catalog, a fenced table or a leftover pending decision requires recovery and refuses backup.
RECOVER TABLE waits for backup metadata capture and pinning, so a backup copies a recovered table or refuses.
The multi-table capture keeps the catalog inventory stable through its cut. Tables created after capture are outside the copy.

Resident pinning flushes staged frames under chunk locks; cold chunks are hard-linked without loading payloads, and file validation/copying occurs after the pin phase.
Accepted frames above a table's cut are excluded; a cold WAL with no such frames preserves its captured whole file, including a recoverable interrupted tail.
`.chunkdb.backup.incomplete` contains `CKBI`; `.chunkdb.restore.incomplete` contains `CKRI`; either guard takes precedence over a completed record.
Writer opening refuses these guards and the completed backup marker; read-only opening refuses the guards and opens a completed backup only after its inventory checks out.
Verification checks inventory, checksums, identities, framing, and revision cuts.

Backup staging names are `<data_dir_id hex32>.<nonce hex32>` under `.chunkdb.backups/`; their source identity records ownership even before writing `.chunkdb.backup.owner`.
The owner record is exactly 56 bytes: `CKBS`, source ID (16 bytes), nonce (32 lowercase ASCII hex bytes), CRC32 over the first 52 bytes.
Each backup, before it stages files, and each single-process writer start remove source-owned staging directories.
They preserve foreign, malformed, nonce-only and symlink entries, and entries holding a backup marker or guard.
A writer start without the exclusive writer lock leaves backup staging in place.
A failed removal is logged as a warning and retried by the next backup or writer start.
Restore validates the complete inventory before publication and gives the root and every table fresh identities.

It rewrites image/WAL header identities/checksums and re-encodes the ledger for the new root without changing its records.
Retained slots start at their table’s cut in the fresh epoch, with a new baseline and no historical archive transfer, marked to resync.
Recoverable WAL tails are normalized before rewriting.
Restore removes the backup marker and publishes the destination with its incomplete guard held until final durable completion.

### Backup stream file

The file is the concatenation of the nonempty [BACKUP STREAM bulk payloads](PROTOCOL.md#backup-stream), in order. The server sends each encoded buffer under its own output progress deadline. Integers are little-endian.
The file begins only after a successful BACKUP STREAM start reply. A [connection-closing reply](PROTOCOL.md#connection-closing-replies) sent at admission is a protocol error frame outside the file.

1. Header `CKST`, version `1:u16`, reserved zero `u16`, creation Unix milliseconds `u64`, table count `u32`, file count `u32`.
2. One descriptor per table. Name length `u32`, name bytes, epoch (16 bytes), completed revision cut `u64`.
3. One frame per file. Path length `u32`, canonical relative path bytes, file length `u64`, and file CRC32 `u32`, followed by exactly that many contents bytes. File paths have at most 4096 bytes and must name a backup inventory artifact.
4. Trailer `CKBE` and a CRC32 `u32` over the header and all table and file descriptors in stream order. File contents have their own CRC32 and are omitted from the trailer digest. EOF follows the trailer.

The table cuts and inventory use the same rules and 1 GiB equivalent marker limit as a directory backup. This includes the canonical INACTIVE `chunkdb.groups.owner` when the source manifest claims it. Restore validates the checksums, trailer, EOF, exact inventory and storage against the cuts before publishing the new catalog.

## Quarantined chunks

`chunkdb_admin quarantine` sets a damaged chunk's files aside offline, under the writer lock.
Each run makes an entry `.chunkdb.quarantine/<chunk stem>.<Unix ms>.<nonce hex8>/` in the table directory, such as `C_3_-1.1795529706868.1a2b3c4d`.
It hard-links the chunk's WAL and image there under their own names, syncs them and the entry, then publishes `quarantine.record` by synced atomic replacement:

1. `CKQR`, format `1:u16`, dimensions `u8`, zero `u8`, table identity (16 bytes).
2. Each active chunk coordinate `i64`, quarantine Unix milliseconds `u64`, file count `u32` (1 or 2).
3. Each file: name length `u32` and the chunk's `.chk` or `.wal` name, length `u64`, CRC32 `u32`.
4. CRC32 over all preceding bytes.

It then marks every healthy slot and all of its partitions to resync and removes the live WAL before the live image, syncing the large-chunk directory after each.
A rerun removes this chunk's entries without a record and matches each remaining live file to a recorded name, length and CRC32.
It verifies every saved file against the record before removing any remaining live files or reporting the chunk as already quarantined.
It refuses a chunk whose deletion boundary sits in a log the inventory does not list, since recovery needs the chunk's files to admit it.
Writers, backups and restores ignore `.chunkdb.quarantine/`; `chunkdb_verify` reports each entry as information, and as a warning a malformed record, an entry without a record, or a live file its record holds.

## Checkpoint and verification boundaries

A checkpoint publishes a complete image through atomic temporary-file replacement before removing or archiving its WAL.
Synced modes, retained history, or the established durability floor require file/directory syncs.
A fresh relaxed store before its first barrier can omit them. Replay validates/skips frames already represented by the image.
Empty-chunk collection records the empty state when needed, removes the image before the live WAL, and retains the durable revision floor.

Explicit present-zero blocks are not collected.
Temporary files use `<target>.tmp.<pid>.<thread>.<clock>.<sequence>` names; writer recovery cleans recognized unpublished artifacts, while read-only opening and verification do not modify them.
`chunkdb_verify --data-dir <path>` checks a catalog or standalone store without repairing it, including its manifest, claimed INACTIVE owner root, bookkeeping and chunk artifacts.
It checks the owner scopes of a `commit_groups` catalog and its tables before replaying chunks.
Its exit status is 0 without warnings/errors, 1 with warnings/errors, and 2 for invalid arguments or an unreadable target.

Findings carry stable codes and relative paths.
See [durability](DURABILITY_CONTRACT.md) for acknowledgement, FLUSH, filesystem sync, and recovery guarantees.
