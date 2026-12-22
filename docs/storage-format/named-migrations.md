# Named migrations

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
Writer recovery validates every participant, then syncs the pending journal file and its containing directory before changing any participant. If either sync fails, recovery stops with the journal in place.

Current bytes must equal before or after bytes, and prepared CREATE must match its image.
A directory move must have exactly one expected identity at its two names.

DROP TABLE and ALTER TABLE ... RENAME TO outside MIGRATE use format version 2 for the grant change, written only when the users file holds grants the change alters:

1. `CKMJ`, version `2:u16`, reserved zero `u16`, data-directory ID (16 bytes); no record.
2. Directory action `u8` (2 drop, 3 rename), table length `u32` and name, table StoreId (16 bytes), operation-name length `u32` and name: `<table>.<16 lowercase hex digits>` under `.chunkdb.dropped/` for a drop, the new table name for a rename.
3. Participant count `u32` (0 or 1): only `chunkdb.users`, with its before-image, encoded as in version 1 with each image bounded by the users-file limit of 64 MiB.
4. CRC32 over all preceding bytes.

It needs no `migrations` feature and has no ledger. Opening a directory with this pending decision requires support for the version 2 format.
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
