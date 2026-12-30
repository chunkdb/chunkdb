# Online backup records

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
BACKUP TO and BACKUP STREAM sample all table revisions at one common cut. On a replication group member that cut is the state after one applied log entry. Each backup record version stores the resulting revision per table. Restore validates each table against its recorded cut.

Inventory paths use canonical `/` separators; absolute roots, drive names, backslashes, NUL, empty components, `.` and `..` are invalid before path conversion/access.
Backup file reads pin regular files and refuse symlink or reparse-point leaves. Hard-linked staging files remain valid inputs.
RESTORE TABLE opens each copied source file relative to its pinned directory and checks the inventoried length and CRC on that handle.
A backup of a replication group member rewrites the root manifest: it clears `quorum_failover`, the membership, the log flag, the term and the vote, and writes the [replication origin](data-directory-manifest.md) of the cut. A backup whose manifest has `quorum_failover` is invalid. The inventory never holds files of the replication log or applied positions.
The inventory includes root metadata, users/ledger/[ranges](ranges.md) when present, table definitions/history, and clocks above cuts.
It also includes initialized markers, stable snapshot generations, slots, images, and bounded WAL copies.
When commits within the cuts have [retained request IDs](request-ids.md#backup), it includes their inventory and an idle transaction slot with its owner marker.
For each marked table in a directory backup, two inventory entries carry the empty shared durability segment and its settled record. These certify the materialized native WAL cut, and restore rewrites both records with the new table epoch. BACKUP STREAM encodes the cut as native WAL for the existing stream inventory. [Materialized backup cut](shared-durability-log.md#materialized-backup-cut)
It excludes archives, recovery intents, secondary index files, count files, quarantined chunks, and the catalog revision and applied catalog records.

Named migration publication and backup metadata capture exclude each other, keeping ledger, schemas and grants coherent; the metadata hold ends before bulk file copying.
Backup waits for an active migration to release metadata admission, then captures its completed outcome.
A fenced catalog, a fenced table or a leftover pending decision requires recovery and refuses backup.
RECOVER TABLE waits for backup metadata capture and pinning, so a backup copies a recovered table or refuses.
The multi-table capture keeps the catalog inventory stable through its cut. Tables created after capture are outside the copy.

Resident pinning flushes staged frames under chunk locks; cold chunks are hard-linked without loading payloads, and file validation/copying occurs after the pin phase.
On Linux and macOS, backup opens each large-chunk directory relative to the pinned table directory without following links. It lists and links files through the same descriptor and checks that the directory names still refer to the captured directories before finishing the table cut.
Accepted frames above a table's cut are excluded; a cold WAL with no such frames preserves its captured whole file, including a recoverable interrupted tail.
`.chunkdb.backup.incomplete` contains `CKBI` and the ordinary restore guard `.chunkdb.restore.incomplete` contains `CKRI`. Reinstating either guard after a failed completion sync preserves its original bytes. Either guard takes precedence over a completed record.
Writer opening refuses these guards and the completed backup marker; read-only opening refuses the guards and opens a completed backup only after its inventory checks out.
Verification checks inventory, checksums, identities, framing, and revision cuts.

An offline stream restore unpacks into `input` inside a private sibling `.chunkdb.backup-input.<target>.<operation>`. The target component encodes the first 8 bytes of the SHA-256 digest of the canonical destination's generic UTF-8 path. The operation is a random 16-byte identifier. Both components use lowercase hex.
The sibling's `owner` file contains `CKBU`, the full target digest, the sibling name, the volume and file identities of the sibling and input directories, and a trailing CRC32. Retry checks this record under the sibling's writer lock before moving `input` to `removing` and deleting the verified directory. These files stay outside the backup inventory.

Backup staging names are `<data_dir_id hex32>.<nonce hex32>` under `.chunkdb.backups/`; their source identity records ownership even before writing `.chunkdb.backup.owner`.
The owner record is exactly 56 bytes: `CKBS`, source ID (16 bytes), nonce (32 lowercase ASCII hex bytes), CRC32 over the first 52 bytes.
Each backup, before it stages files, and each writer start remove source-owned staging directories.
They preserve foreign, malformed, nonce-only and symlink entries, and entries holding a backup marker or guard.
A failed removal is logged as a warning and retried by the next backup or writer start.
Restore validates the complete inventory before publication and gives the root and every table fresh identities.

It rewrites image/WAL header identities/checksums and re-encodes the ledger for the new root without changing its records.
The ranges keep their records, also the group that owns them. Their file gets the new directory ID, no log position and the new epochs of the parts that ended.
A backup is valid only if its parts are exactly those that its ranges ask for.
Retained slots start at their table’s cut in the fresh epoch, with a new baseline and no historical archive transfer, marked to resync.
Recoverable WAL tails are normalized before rewriting.
Restore removes the backup marker and publishes the destination with its incomplete guard held until final durable completion.
