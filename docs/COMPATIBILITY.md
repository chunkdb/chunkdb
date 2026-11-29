# Compatibility within 2.x

The 2.0 protocol, CQL statements, on-disk format and durability guarantees grow additively throughout 2.x. A later 2.x server supports the 2.0 client surface and reads valid 2.0 data. An incompatible change requires 3.0.

## Connect a client

Begin with `HELLO 3`. A server rejects an unsupported protocol version before executing statements. Protocol 3 keeps existing statements, parameter and reply types, and their meanings. Clients should ignore unfamiliar map keys and check the HELLO feature list before using optional capabilities. See [Protocol](PROTOCOL.md) and [CQL](CQL.md).

Check for HELLO capability `block_value_lookup` before sending GET BLOCKS FROM ... WHERE or ALLOW SCAN. The HELLO option `block_value_lookup=true` opts the connection into explicit scan admission for larger rectangular GET BLOCKS WHERE. Existing clients that use their previous HELLO and rectangular syntax keep coordinate scanning.

The Go, JavaScript and CLI packages version independently. Use a client that speaks protocol 3 and supports the statements and reply forms your application needs. A 2.0 server only understands capabilities it implements.

Use an epoch and producing revision for a feed or scan position. Use the chunk version returned by a read as an equality token for a conditional write. Versions can reflect a name floor after SWAP TABLES, RENAME TO or RESTORE TABLE. DESCRIBE reports the table epoch and completed frontier, which can be null in read-only mode. GET BLOCK WITH VERSION returns null when there is no retained version, including after tombstone compaction. Collection preserves an empty chunk's version and commit time while that identity is retained, across eviction and restart.

## Open stored data

The server checks a data directory's manifests, feature masks, geometry and owned metadata before serving it. Keep the manifests, version clocks, initialized markers and other required artifacts together. Table geometry is fixed. Use [backup and restore](BACKUP.md) to move a complete data set. See [Storage format](STORAGE_FORMAT.md) for the supported layouts.

| Unknown feature bit | What the server allows |
| --- | --- |
| `incompat` | Opening is refused, even if the feature's records are absent. |
| `ro_compat` | Only read-only opening. |
| `compat` | Opening is allowed. A writer that does not understand the extension can discard it. |

New directories enable the registered baseline features. Older layouts outside the supported format are rejected. To move their data, read it with a server that supports the source format and write it to 2.0 through a client. Users files of version 2 are supported and the next users change saves version 3. Earlier users files are refused.

## Enable a feature

Use SHOW STATUS to inspect recorded directory and table masks, enabled names and protected activation state. Use `ENABLE FEATURE 'name'` with ADMIN on `*` to add a registered feature. A directory needs `feature_activation` before enabling other features. Activation only adds bits.

Upgrade binaries that access the directory before enabling a bit they lack. To return to a binary that lacks the bit, restore a whole consistent backup from before activation with a tool that supports that backup's features. Removing records or manually clearing bits is unsafe. Restore requires `table_lineage` on backed-up tables.

Starting a writer with `--archive-dir` or `--archive-command` durably enables the opt-in `wal_archive` bit at startup without a separate CQL command. The bit remains set when archiving stops. Take the rollback backup before the first startup with either flag if you need to return to a binary without archive support. See [WAL archive](SERVER_FLAGS.md#wal-archive).

`ENABLE FEATURE 'secondary_indexes'` records incompatibility bit `0x1000` in the directory manifest. Older binaries refuse the directory from that point, including after its last index is dropped. CREATE INDEX also records the bit and option 17 in the affected table manifest so detached tables keep the same admission check. DROP INDEX clears the table bit and option when its last index is dropped.

Enable `wal_archive_time` explicitly and restart with the same archive configuration to publish time certificates. The bit remains set when archiving stops.

<!-- Next free incompatibility bit is 0x2000. -->

| Bit mask | Feature | Scope and owned metadata | Rollback backup |
|---|---|---|---|
| `0x1` | `feed_slots` | Tables: slots, feed archive, writer identity and collection records. | Before the feature was enabled. |
| `0x2` | `migrations` | Directory: migration ledger and redo decisions. | Before the feature was enabled. |
| `0x4` | `table_lineage` | Tables: parent epoch and fork revision. | Before the feature was enabled. |
| `0x8` | `slot_filters` | Tables: stable projection IDs and persisted filters. | Before the feature was enabled for a binary without `slot_filters`, or before slots using multi-area or channel filters were created for a binary that lacks support for those filters. |
| `0x10` | `feature_activation` | Directory: checked activation decisions. | Before the feature was enabled. |
| `0x20` | `chunk_model` | Directory and tables: dimensional geometry, both column domains, sectioned forms, and retained coordinate decisions. | A reader must support bit `0x20` to open the current layout. |
| `0x40` | `commit_groups` | Directory and tables: the commit owner scope and its canonical owner root, created INACTIVE. | Before the feature was enabled. |
| `0x80` | `catalog_revision` | Directory: `chunkdb.catalog`, the catalog epoch and revision of WATCH CATALOG. | Before the feature was enabled. |
| `0x100` | `slot_partitions` | Directory and tables: partitioned slot records and per-partition positions (slot header flag `0x4`). | Before the feature was enabled. |
| `0x200` | `messages` | Directory and tables: MESSAGE WAL metadata of published messages. | Before the feature was enabled. |
| `0x800` | `wal_archive` | Directory: continuous WAL archive chains. | Before the feature was enabled. |
| `0x1000` | `secondary_indexes` | Directory: index activation. Tables: index definitions and derived runs. | Before the feature was enabled. |
| `0x4000` | `wal_archive_time` | Directory: durable time floor for certified WAL archive bounds. | Before the feature was enabled. |
| `0x400` | `write_tags` | Directory and tables: WRITE_TAG WAL metadata of tagged commits. | Before the feature was enabled. |

The [slot file header](STORAGE_FORMAT.md#feed-slots-and-archives) requires support for each recorded flag. Flag `0x2` marks multi-area slots, `0x4` marks partition records, and `0x8` marks channel filters. The partition flag stays set after it is first written. Clients check HELLO for `slot_partitions` before using PARTITIONS or PARTITION, and for `watch_channel` before using CHANNEL. Use a backup predating any feature or flag the target binary lacks. With `commit_groups`, a named table entry that is a symlink or junction refuses opening. Without that feature, the server skips such an entry with a warning.

An older binary can refuse a pending migration that exceeds its previous journal or users image limit. Finish migration recovery with the newer binary before downgrading.

The directory records the enabled features and each table manifest records its table features. Writer startup completes a surviving activation decision. Read-only startup refuses a pending decision. If publication is uncertain, the server returns OUTCOME_UNKNOWN and fences serving until recovery. A directory without a manifest that has undecided creation temporary files is refused and those files are kept. Use an empty directory for a fresh store.

## Restore and resume

Restore keeps committed revisions and creates new table epochs with the backed-up epoch and cut as their immediate lineage. A parent position can continue only when the server can prove the required replay prefix, including an exact fork with no missing changes. A backup holds state at its cut. It excludes archived catch-up history. After a later crash or restart, the absence of chunk files cannot prove the prefix is complete. A watch without sufficient history receives resync with the lineage.

Archive restore by exact seal accepts format 3 and newer. Revision restore needs a format-4 or newer anchor. Time restore needs a fresh directory backup taken after a format-5 seal. A tool that lacks `wal_archive_time` cannot open directories or backups that record it.

Before shipping its first covered seal, the writer durably upgrades the local archive session. A format-3 writer refuses to resume that session with either archive option. Starting without archiving ends the chain and allows an older writer if it supports all recorded directory features.

## Stable boundaries

The [durability contract](DURABILITY_CONTRACT.md) applies throughout 2.x. The server supports one writer per data directory, [WATCH REPLICATION](reference/FEED.md#watch-replication) and single-table [follower APPLY](reference/FEED.md#apply). Transactions can read several tables and write one. Distributed commits and shared multi-writer operation are outside the contract.

Native platforms are Linux, macOS and Windows 10 or later. Native Windows TLS uses [MSYS2 UCRT64 and OpenSSL](WINDOWS_NATIVE.md). The filesystem and devices must support the required durability operations.

[Metric names, types and label names](EXPORTER.md#metrics) are stable within 2.x. Internal C++ symbols, diagnostic log text and benchmark results are outside this policy.
