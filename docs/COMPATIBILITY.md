# Compatibility within 2.x

The 2.0 protocol, CQL statements, on-disk format and durability guarantees grow additively throughout 2.x. A later 2.x server supports the 2.0 client surface and reads valid 2.0 data. An incompatible change requires 3.0.

## Connect a client

Begin with `HELLO 3`. A server rejects an unsupported protocol version before executing statements. Protocol 3 keeps existing statements, parameter and reply types, and their meanings. Clients should ignore unfamiliar map keys and check the HELLO feature list before using optional capabilities. See [Protocol](PROTOCOL.md) and [CQL](CQL.md).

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

| Feature | Data it governs |
| --- | --- |
| `feed_slots` (`0x1`) | Table slots, archive and feed WAL metadata. |
| `migrations` (`0x2`) | Directory migration ledger and recovery decisions. |
| `table_lineage` (`0x4`) | Table parent epoch and fork revision. |
| `slot_filters` (`0x8`) | Table slot filters and stable projection IDs. |
| `feature_activation` (`0x10`) | Directory activation decisions. |
| `chunk_model` (`0x20`) | Directory and tables. Required for the current dimensional format and both column domains. |
| `commit_groups` (`0x40`) | Directory and tables. The commit owner scope and canonical owner root, created INACTIVE. |
| `catalog_revision` (`0x80`) | Directory catalog epoch and revision for WATCH CATALOG. |
| `slot_partitions` (`0x100`) | Directory and tables. Partitioned slot records and their per-partition ACKs. |
| `messages` (`0x200`) | Directory and tables. Message WAL metadata. |
| `wal_archive` (`0x800`) | Directory. Continuous WAL archive chains. |

The [slot file header](STORAGE_FORMAT.md#feed-slots-and-archives) requires support for flag `0x2` for multi-area slots and flag `0x4` for partition records. The partition flag stays set after it is first written. Clients check for the `slot_partitions` HELLO capability before using PARTITIONS or PARTITION. Use a backup predating any feature or flag the target binary lacks. With `commit_groups`, a named table entry that is a symlink or junction refuses opening. Without that feature, the server skips such an entry with a warning.

The directory records the enabled features and each table manifest records its table features. Writer startup completes a surviving activation decision. Read-only startup refuses a pending decision. If publication is uncertain, the server returns OUTCOME_UNKNOWN and fences serving until recovery. A directory without a manifest that has undecided creation temporary files is refused and those files are kept. Use an empty directory for a fresh store.

## Restore and resume

Restore keeps committed revisions and creates new table epochs with the backed-up epoch and cut as their immediate lineage. A parent position can continue only when the server can prove the required replay prefix, including an exact fork with no missing changes. A backup holds state at its cut. It excludes archived catch-up history. After a later crash or restart, the absence of chunk files cannot prove the prefix is complete. A watch without sufficient history receives resync with the lineage.

## Stable boundaries

The [durability contract](DURABILITY_CONTRACT.md) applies throughout 2.x. The server supports one writer per data directory and single-table [follower APPLY](reference/FEED.md#apply). Distributed commits and shared multi-writer operation are outside the contract.

Native platforms are Linux, macOS and Windows 10 or later. Native Windows TLS uses [MSYS2 UCRT64 and OpenSSL](WINDOWS_NATIVE.md). The filesystem and devices must support the required durability operations.

[Metric names, types and label names](EXPORTER.md#metrics) are stable within 2.x. Internal C++ symbols, diagnostic log text and benchmark results are outside this policy.
