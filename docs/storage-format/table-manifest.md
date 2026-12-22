# Table manifest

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

Options use the same TLV layout as the [root manifest](data-directory-manifest.md):

<!-- Next free table manifest option is 19 (7 retired). -->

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
| 11 | completed fork revision `u64`, including zero, followed by `u8` value 1 only for a partial restore | absent |
| 12 | table file byte limit `u64`, positive | absent (no limit) |
| 13 | `expire_column`: block column ID `u32`, nonzero, of an unsigned 64-bit column | absent: no expiry |
| 14 | follower base revision `u64`, including zero | absent |
| 15 | name floor `u64`, positive | absent |
| 16 | immutable 40-byte commit-owner scope | required exactly with `commit_groups` |
| 17 | fixed-width secondary index definitions | absent |
| 18 | secondary index definitions when at least one has a `PREFIX` | absent |

Catalog tables repeat their directory's exact scope and require its admitted directory context when opened.
A standalone table uses role 1 with its own `store_id` as the scope's directory identity; opening an isolated catalog table does not infer standalone ownership.
Scope is separate from mutable options and survives schema, option, lineage and name-floor replacements.

Each known option appears at most once; absent options take defaults, and incorrect lengths or values are invalid.
The table feature `shared_durability_log` requires durability value 1 or 2. A catalog fences a table whose manifest claims the feature with relaxed durability.
Types 8 and 9 are written only for explicit table overrides; leaving them absent preserves inheritance across restart and unrelated option changes.
Type 7 is not a known option.
Type 13 is written only while the table has an `expire_column`; a manifest whose type 13 names no unsigned 64-bit block column, or one a pending narrowing changes, is refused, and so is any change that would write one.
Type 12 is written only while the table sets a limit; a build without it refuses to open such a table until `ALTER TABLE ... SET max_disk_bytes = 0` removes it.
The table feature `secondary_indexes` (`0x1000`) requires exactly one of types 17 and 18. See [secondary index definitions](secondary-indexes.md#secondary-indexes) for their layouts.

Type 15 is the name floor: SWAP TABLES, ALTER TABLE ... RENAME TO and RESTORE TABLE write the directory version floor there for an ordinary table, synced before the name changes, when it is higher than the table's name floor.
A written chunk whose stored revision is below it reports the name floor as its version to clients and to IF VERSION; its stored revision keeps its value, and the table's clock opens strictly above the name floor.
A build that does not know type 15 refuses the manifest.
SWAP TABLES, ALTER TABLE ... RENAME TO and online RESTORE TABLE refuse an effective name floor that leaves too little space for a reservation above it before publishing an ordinary table under the new name.
Types 10 and 11 belong to incompatibility feature `table_lineage` (`0x4`) and must appear together.
The parent epoch differs from the table's current epoch; the fork revision preserves its exact unsigned value.
New tables omit both fields.
Schema and option replacements preserve lineage, the follower marker, the name floor, secondary index definitions and unknown compatible option entries.
Restore writes its checked fork-successor clock before publishing the new epoch and immediate-parent fields, and the restored table opens at least at the directory version floor and above its name floor.
Restore writes type 11 with length 9 and a final byte of 1 if the area selection removed chunk files or coordinate-index records, or if the backup lists skipped chunks for this table. That byte makes the parent position ineligible for WATCH resume. Other restores write length 8. A build that accepts only length 8 refuses to open the marked manifest.
Committed image and WAL revisions retain their numeric values; reserved tokens belonging to the parent epoch do not set the restored frontier.

Type 14 marks a follower table, which changes only through APPLY; its store id is the primary's epoch.
A build that does not know type 14 refuses to open the table.
At a start the follower's completed revision is the higher of the base revision and the highest revision its coordinate index recovers; its version clock starts above it, below the persisted ceiling when that is higher.
The base revision is zero after CREATE. APPLY of a schema push replaces the manifest once with the next schema version and that push's revision as the base.
A follower reports the primary's versions and opens its clock independently of the directory version floor and the table name floor.
An offline backup or WAL archive restore removes the follower marker and assigns a new table epoch, with lineage identifying the source epoch and restore cut.
