# Directory layout

```text
data_dir/
  chunkdb.manifest                    data-directory identity, features, version floor
  chunkdb.catalog                     catalog epoch and revision of WATCH CATALOG, with catalog_revision
  chunkdb.follow                      upstream epoch and revision of APPLY CATALOG, with catalog_apply
  chunkdb.users                       user verifiers and grants, when authentication is configured
  chunkdb.migrations                  completed named migration records, when present
  chunkdb.migration.pending           decided migration, or DROP TABLE or RENAME TO grant change, awaiting completion, when present
  chunkdb.groups.owner                commit owner root, initially INACTIVE
  chunkdb.transactions                transaction slot, from the first cross-table COMMIT or commit with an ID
  chunkdb.transactions.owner          marker that the slot has been used, kept with it
  chunkdb.requests                    retained results of commits with an ID, from the first of them
  chunkdb.bootstrap.pending           creation decision, until creation completes
  chunkdb.feature.pending             decided feature activation, until it completes
  chunkdb.replication.pending         checked genesis and membership decision, until bootstrap completes; the only file of a directory that asks to join a group
  chunkdb.replication.log             checked managed directory log, required once membership is published
  chunkdb.replication.segments/       entries of a version 4 directory log, from the first start with synchronous writes
  chunkdb.replication.inventory       sealed artifact inventory, including the applied table cut
  chunkdb.replication.install         checked snapshot, table or log installation decision
  chunkdb.replication.apply           checked managed catalog apply decision, until replay settles; with synchronous writes the last table change begun, keep with the directory log
  chunkdb.replication.applied         checked applied position bound to the committed prefix, keep with the directory log
  .chunkdb.lock/                      process locks and writer diagnostics
  .chunkdb.lock/serving.lock          shared live-reader lease, exclusive for managed replication
  .chunkdb.lock/server.phase          how far the running server is since its start, for the container check
  .chunkdb.lock/replication.stage/    incoming files and parked tables during guarded installation
  .chunkdb.lock/replication.trees/    received table trees until their installation
  .chunkdb.lock/replication.waiting/  empty stand-in directory of a server that waits for its group, removed when the wait ends
  .chunkdb.lock/replication.copies/   private copies of the leader's tables for other members, removed at startup
  .chunkdb.staging/                    table creation, restore and promotion staging
  .chunkdb.table_generation           checked generation of guarded table moves, when present
  .chunkdb.dropped/                    tables renamed out of the catalog
  .chunkdb.backups/                    temporary pinned backup files
  chunkdb.swap.pending                interrupted guarded table swap or promotion, when present
  tables/.chunkdb.swap.<16 hex>/      parked table during a guarded swap
  .chunkdb.archive/                    WAL archive files waiting to be shipped, and the chain file
  tables/<name>/
    table.manifest                    identity, geometry, options, schema history
    chunkdb.native-wal.pending        decided conversion to native WAL, until it completes
    chunkdb.version                   reserved revision ceiling
    chunkdb.position                  last revision without a chunk, replication groups only
    chunkdb.feed-recovery             optional ceiling for uncertain live resumes
    chunkdb.snapshot                  checked writer-session crash fence
    chunkdb.snapshot.live             volatile mapped artifact generation
    chunkdb.snapshot.changes          volatile coordinate change ring
    .chunkdb.lock/snapshot.writer     writer-lifetime coordination lock
    .chunkdb.lock/snapshot.owner      lock that excludes a second writer
    .chunkdb.initialized              checked revision-clock initialization marker
    .chunkdb.intents/                  transaction recovery intents
    .chunkdb.durability/               table-local shared durability log, when marked
      segment-0000000000000001         checked append-only segment
      settled                         checked recovery position and close certificate, when published
    chunkdb.slots                     persisted feed slots, when present
    chunkdb.index                     checked shard inventory and deletion floor
    .chunkdb.feed/                     archived WALs and base images
    L_<lx>_<ly>/C_<cx>_<cy>.chk         checkpoint image
    L_<lx>_<ly>/C_<cx>_<cy>.wal         live delta log
    L_<lx>_<ly>/C_<cx>_<cy>.count       present-block count of the latest image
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
SHOW TABLE STATS reports the lengths of these live images, WALs and index files. The local feed archive contributes to `archive_bytes`. The archiver samples continuous archive WALs separately by table epoch at the directory destination or in command staging and publishes the count as `wal_archive_bytes`. See [Table stats](../reference/chunks/table-stats.md#table-stats).

The exclusive writer's `data_dir/.chunkdb.lock/writer.meta` holds its identity and heartbeat. The `heartbeat_ms` field is an unsigned decimal Unix timestamp in milliseconds, refreshed every 250 ms while the writer holds the lock.
The reader accepts up to 4096 bytes. The last record remains after shutdown and its timestamp is diagnostic. A writer can archive a stale local record in the same directory as `writer.meta.stale.<unix_ms>`. See [writer ownership](../durability/writer-ownership.md#writer-ownership).

`data_dir/.chunkdb.lock/server.phase` is text with one `name=value` in a line: `version`, `phase` and `started`, which is 1 once [`chunkdb-healthcheck started`](../MONITORING.md#when-a-server-has-started) can pass. On Linux `pid`, `start_ticks` and `boot_id` name the process that wrote it, with the start time from `/proc/<pid>/stat` and the boot ID of the kernel. The server writes no phase before it has accepted the directory, so a refused start leaves none. The server that holds the writer lock replaces the file when the phase changes and does not sync it. A file of another process says nothing, and the file can be deleted at any time while the server is stopped.

The catalog's directory names match `[a-z0-9][a-z0-9_-]{0,63}`, excluding `con`, `prn`, `aux`, `nul`, `com0`–`com9` and `lpt0`–`lpt9`; CQL identifiers follow the grammar in [CQL](../cql/names-values-and-options.md).
Entries in `tables/` with invalid names are ignored; a table directory with a valid name and no manifest is damage.

Creation prepares a complete table under `.chunkdb.staging/`, publishes it by a rename that cannot replace an existing table, then syncs both parents.
RESTORE TABLE builds its table the same way: it copies the backed-up table under `.chunkdb.staging/`, rebinds it to a new epoch and syncs it before that rename.
`chunkdb_restore --table` does the same offline; with `--area` it first removes from the copy the images, WALs and coordinate-index records of chunks outside the area, rewriting each changed log and the inventory with synced atomic replacement.
When the named backup path is missing at source resolution, RESTORE TABLE returns INVALID_ARGUMENT before creating a staged table.
If the destination enables `write_tags`, RESTORE TABLE can add that bit to the staged table manifest after validating the backup and its WALs under their source feature masks.

During `--until-revision` and `--until-time`, the destination's `.chunkdb.restore.incomplete` starts with the ASCII string `chunkdb archive revision restore` and a newline. It then contains a phase byte (0 for staging, 3 for installed), zero or more entries, and a little-endian CRC32 over the preceding bytes. Phase 3 inserts three 32-byte digests after the phase byte in order. They hold the selected catalog seal's coverage, the request SHA-256, and the installed catalog SHA-256. The request hash covers the serialized source backup marker, the seal coverage, a selector byte (0 for revision, 1 for time), the requested point as a little-endian `u64`, the canonical backup and archive paths (each a little-endian `u64` length followed by UTF-8 bytes), then the table selector bytes. The catalog hash covers the directory manifest's SHA-256 followed by each table in name order, with a name length `u8`, its name, and the table manifest's SHA-256.

Each ancestor created by offline restore starts with `.chunkdb.restore-parent`, containing the four bytes `CKRP`. Restore syncs the directory containing that ancestor before removing the marker and syncing the ancestor itself. A private sibling `.chunkdb.restore-cleanup.<hex32>` isolates an incomplete entry before restore verifies its identity and removes it. An interrupted attempt can leave that private directory for inspection. Offline restore also stages its work in siblings of the destination named `.chunkdb.restore-table.<hex32>`, `.chunkdb.restore-claim.<hex32>` and `.chunkdb.restore-work.<hex32>`.
Each ownership entry has a name length `u8`, the top-level name bytes, a native volume or device `u64`, and a 16-byte native file identity. POSIX stores the inode as a little-endian `u64` followed by eight zero bytes. The catalog manifest is the last installed entry. The guard is removed when publication completes.

SWAP TABLES syncs both tables' WALs, closes them, and marks their slots to resync.
Linux and macOS exchange the directories atomically and sync `tables/`. Windows uses the [swap guard](table-directory-guard.md#table-directory-guard).
RENAME TO syncs the table's WAL, closes it, renames `tables/<a>/` to `tables/<b>/` without replacing an entry and syncs `tables/`; a crash leaves the table under one name, with its files unchanged.
DROP raises and syncs the root version floor before moving the closed table into `.chunkdb.dropped/`.
The rename commits the drop. A writer with the exclusive lock can finish deletion at startup.
Writer startup recovers decided migrations and then a pending swap or promotion before interrupted-table cleanup and table opening.
Startup and RECOVER TABLE only remove interrupted entries from `.chunkdb.staging/` and `.chunkdb.dropped/` while holding the catalog's exclusive writer lock.
RECOVER TABLE finishes a pending swap or promotion that names the table, cleans up that table's entries, then opens `tables/<name>/` when it exists.
It never completes a decided migration; a pending decision fences the catalog until writer startup.
A failed sync of a live artifact or its directory fences the open table. A temporary file whose sync fails before publication is discarded. A visible commit intent whose directory sync failed is left in place for the next writer recovery.
A fresh catalog has no tables.

Writers discover and replay table artifacts during admission. A marked standalone synced writer recovers its shared durability log before discovering the native WALs. Resident chunks load lazily. See [Shared durability log](shared-durability-log.md).
