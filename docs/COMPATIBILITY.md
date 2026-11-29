# Compatibility

This policy covers chunkdb 2.0's [protocol 3](PROTOCOL.md), [CQL](CQL.md), [on-disk format](STORAGE_FORMAT.md) and [durability contract](DURABILITY_CONTRACT.md).
Within 2.x, protocol and storage changes are additive.
Clients that use the 2.0 surface and data written by 2.0 work with every later 2.x server.
Removing or incompatibly changing that surface requires 3.0.

## Protocol and clients

Existing statements, parameters, response types and meanings remain compatible.
Later 2.x servers may add commands, optional clauses and map keys; clients must ignore unfamiliar map keys.
A connection begins with `HELLO 3`; another version is refused without executing statements.
Producing revisions are ordered within a table epoch. Chunk versions may reflect a name floor after SWAP TABLES, RENAME TO or RESTORE TABLE. Use returned chunk versions as equality tokens for conditional writes.
DESCRIBE exposes that epoch and a completed revision frontier; read-only mode returns null for an unknown frontier.
GET BLOCK WITH VERSION returns null when no committed version remains retained, including identities forgotten by tombstone compaction.
Collection retains an empty chunk's producing version and time across eviction and restart.
Versions retain their meaning across eviction and restart while their committed state remains retained.

The Go, JavaScript and CLI packages version independently.
Use a package that supports protocol 3 and the APIs your application needs; package version numbers need not equal the server's version.
This promise does not make new 2.x commands available on a 2.0 server.

## Stored data

Every later 2.x server reads valid data written by 2.0, preserving existing fields and their meanings.
Manifests record feature flags; sections, options and WAL records can grow behind those flags.

Unknown incompatible features prevent opening.
Unknown read-only-compatible features permit only read-only opening.
Compatible features may be ignored.

An older binary is not required to open data that uses a newer feature it does not implement.
ENABLE FEATURE 'secondary_indexes' records incompatibility bit `0x1000` in the directory manifest. Older binaries refuse the directory from that point, including after its last index is dropped. Table manifests with indexes also carry bit `0x1000` and option 17 so detached tables keep the same admission check. DROP INDEX clears the table bit and option when its last index is dropped.

Upgrade the binary before enabling such a feature.
Use `ENABLE FEATURE '<name>'` with ADMIN on `*` for directory-wide activation. Activation never clears existing bits. CREATE INDEX and DROP INDEX manage the table-local bit.
Starting a writer with WAL archiving also enables the directory's `wal_archive` bit.
ENABLE FEATURE refuses any other feature while the directory lacks `feature_activation`; every directory a 2.0 build creates has it.
A durable activation decision finishes during writer startup; read-only opening refuses a pending decision.
An uncertain activation publication returns OUTCOME_UNKNOWN and fences serving until recovery.
`SHOW STATUS` reports recorded directory and table masks, known enabled names, and protected activation state.
Later 2.x servers still open valid 2.0 data.

<!-- Next free incompatibility bit is 0x2000 (0x400 for write_tags, 0x1000 for secondary_indexes). -->

| Bit mask | Feature | Scope and owned metadata | Rollback backup |
|---|---|---|---|
| `0x1` | `feed_slots` | Tables: slots, archive, writer identity and collection records. | Before the feature was enabled. |
| `0x2` | `migrations` | Directory: migration ledger and redo decisions. | Before the feature was enabled. |
| `0x4` | `table_lineage` | Tables: parent epoch and fork revision. | Before the feature was enabled. |
| `0x8` | `slot_filters` | Tables: stable projection IDs and persisted filters. | Before the feature was enabled for a binary without `slot_filters`, or before slots using multi-area or channel filters were created for a binary that lacks support for those filters. |
| `0x10` | `feature_activation` | Directory: checked activation decisions. | Before the feature was enabled. |
| `0x20` | `chunk_model` | Directory and tables: dimensional geometry, both column domains, sectioned forms, and retained coordinate decisions. | A reader must support bit `0x20` to open the current layout. |
| `0x40` | `commit_groups` | Directory and tables: the commit owner scope and its canonical owner root, created INACTIVE. | Before the feature was enabled. |
| `0x80` | `catalog_revision` | Directory: `chunkdb.catalog`, the catalog epoch and revision of WATCH CATALOG. | Before the feature was enabled. |
| `0x100` | `slot_partitions` | Tables: partitioned slot records and per-partition positions (slot header flag `0x4`). | Before the feature was enabled. |
| `0x200` | `messages` | Directory and tables: MESSAGE WAL metadata of published messages. | Before the feature was enabled. |
| `0x800` | `wal_archive` | Directory: continuous WAL archive chains. | Before the feature was enabled. |
| `0x1000` | `secondary_indexes` | Directory: index activation. Tables: index definitions and derived runs. | Before the feature was enabled. |

A reader or writer must support every recorded incompatibility bit, even when its owned records are absent.
A binary with `slot_filters` also needs multi-area slot support to open tables whose [`chunkdb.slots`](STORAGE_FORMAT.md#feed-slots-and-archives) header carries flag `0x2`.
A binary needs partitioned slot support to open a slot record file with header flag `0x4`, independently of the area-count flag. A reader that recognizes only one of these flags refuses files carrying the other flag.
A slot record header carrying flag `0x8` requires channel filter support.
To use a binary lacking a feature, restore the whole consistent backup identified above.
Use a restore tool that supports that backup's recorded features; restore refuses backed-up tables without `table_lineage`, which every table a 2.0 build creates has.
Dropping records or manually clearing masks does not establish a supported rollback.
In a directory with `commit_groups`, an entry of `tables/` with a table name that is a symlink or junction refuses opening; a directory without the feature still skips it with a warning.
A directory or standalone store that has no manifest and holds `chunkdb.manifest.tmp.*`, `table.manifest.tmp.*` or `chunkdb.index.tmp.*` files without a creation decision, such as those left by a crash of an earlier build, refuses opening and keeps them; remove them, or the whole directory, to create it again.
New directories enable the baseline features at creation and enable `wal_archive` when explicitly enabled.

Restore records the immediate parent epoch and completed backup cut, preserving committed revision values within a new epoch.
A parent position continues only when its required prefix survives or a proven exact-fork boundary needs no missing changes.
Backups contain state at their cuts, without archived catch-up history.
After later crashes or restarts, absent chunks cannot prove no history was lost; requests without durable proof receive lineage-bearing resync.

Table geometry is immutable and validated against its manifest.
Keep manifests, revision clocks, initialized markers and all other required artifacts together in a consistent backup.
2.0 accepts only its documented directory and file layouts and never converts another layout in place.

## Data and clients of 1.x

chunkdb 2.0 requires its supported manifest and storage layout. It rejects older layouts it cannot read and has no in-place conversion tool.
To keep data in an incompatible directory, read it with a server that supports its format and write it to a 2.0 server with a client.
A 1.x client does not send `HELLO 3`, so its first statement receives PROTOCOL and the connection closes.
Users files of version 2 are read and rewritten as version 3 on the next user change; earlier users files are refused.

## Boundaries

The durability modes and `FLUSH WAL` preserve their documented guarantees throughout 2.x.

Supported native platforms are Linux, macOS, and Windows 10 or later.
Native Windows TLS uses MSYS2 UCRT64 and its OpenSSL package.
MSVC and other Windows TLS distributions are outside the validated toolchain boundary.
Filesystem and device sync semantics remain prerequisites for durability.

Metric names, types and label names are fixed for 2.x; see [Metrics](EXPORTER.md#metrics).
Internal C++ symbols, diagnostic log text and benchmark results are not protocol or storage compatibility guarantees.
Only one server writes a data directory.
[APPLY](reference/FEED.md#apply) accepts single-table replication pushes into followers. Shared multi-writer operation and distributed commits are unavailable.
See [known limitations](KNOWN_LIMITATIONS.md) before selecting runtime options.
