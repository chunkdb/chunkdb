# Secondary indexes

A secondary index finds blocks by the value of one block column without reading every chunk.
The internal component implements key encoding, files, layers, recovery and verification against a caller-supplied chunk source.
The statements, table integration and query behavior below describe the planned interface.
Chunk state stays the only source of truth: an index is derived data, every index candidate is checked against the chunk, and a lost or damaged index is rebuilt from chunk state.

## Statements

`CREATE INDEX [IF NOT EXISTS] name ON t (column [PREFIX n])` and `DROP INDEX [IF EXISTS] name ON t` need ADMIN on the table.
An index covers one block column of type u8 to u64, i8 to i64, bool, f32, f64, bits(N), text(max) or bytes(max); chunk columns are not indexed.
A text or bytes column with max above 256 needs `PREFIX n` with 1 <= n <= 256, else CREATE INDEX is refused; PREFIX on any other column is refused.
A table holds at most 16 indexes, each name unique in the table, `[a-z_][a-z0-9_]*` and at most 63 bytes.
`GET BLOCKS FROM t WHERE condition [COLUMNS ...] [LIMIT n] [AFTER ...] [ALLOW SCAN]` returns rows `[x, y(, z), values...]` of present blocks for which the condition is true.
It has no selector: `GET AREA|BLOCKS <sel> FROM t` (#145) reads a region, `GET BLOCKS FROM t WHERE` looks blocks up by value.
DESCRIBE lists the indexes as `indexes: [{name, column, prefix, state}]`, and WATCH CATALOG reports CREATE INDEX and DROP INDEX as table changes carrying that map.
HELLO adds feature `secondary_indexes`.

## Index selection

The condition is split into its top-level AND conjuncts.
The first conjunct that compares an indexed column with constants or parameters selects the index: `=`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `IN (...)` and `IS NOT NULL`; for bits(N) only `=` and `IN`.
Conjuncts are read in written order, so a statement chooses its index by putting that conjunct first.
The chosen conjunct becomes one or more key ranges; every candidate block is then read under its chunk's shared lock and the whole condition is evaluated on it, the chosen conjunct included.
Key ranges are built from the typed constants of the planned condition, so with an f32 index `WHERE f = 0.1` seeks the f32 value that 0.1 rounds to, as the condition compares it (#299).
Without a usable conjunct, GET BLOCKS is refused with `INVALID_ARGUMENT reason=no_index` naming the columns of the condition, unless the statement ends with ALLOW SCAN.
ALLOW SCAN without a usable index walks populated chunks in ascending coordinate order, as SCAN CHUNKS WHERE does, and LIMIT counts the blocks it visits.
A scanned page can therefore return no rows with `more` true; its `after` then names the last block it visited, and the next page continues after it.
NULL, NaN and absent blocks have no index entry, so `IS NULL`, `<> v`, `NOT` and conditions on NaN need ALLOW SCAN.

## Keys and order

An entry is `(key, chunk coordinates, block index)`; entries sort by key bytes, then coordinates ascending by x, y, z, then block index.
Pages through an index follow that order, and `AFTER` takes the last row's value and block coordinates: `AFTER value x y [z]`.
Unsigned integers are big-endian at their width; signed integers flip the sign bit, then big-endian.
Floats map -0 to +0, then flip the sign bit of a positive value or every bit of a negative one, so key order is numeric order; NaN has no entry.
bool is one byte; bits(N) is its packed bytes.
Text and bytes are their bytes with 0x00 written as 0x00 0xFF and the value ended by 0x00 0x00, so a shorter value sorts first and the coordinates that follow cannot change value order; text compares bytewise as in conditions.
With `PREFIX n` the key is the first n bytes of the value, encoded the same way; a match on the prefix is only a candidate, and the value itself is compared when the candidate is checked.
A value longer than its prefix still has one entry; values sharing a prefix sort by coordinates.

## Structure

The component keeps its in-memory delta in one map keyed by chunk coordinates and holds up to 8 immutable runs on disk, newest first.
A run holds its entries sorted, and a chunk table: every chunk the run covers with the revision whose state produced its entries.
A chunk's entries come from the newest layer that covers it, the delta included; older layers' entries for that chunk are ignored when read and dropped when runs merge.
The delta covers each chunk written since the newest run was published: the chunk's full entry set, ordered, with its revision.
An in-memory map from chunk coordinates to the newest covering layer serves both reads and maintenance; it costs about 32 bytes per covered chunk.
Runs merge when there are more than 8, or when the delta's entries reach a quarter of the base run's; a merge writes one run and drops the inputs.
An entry removed after an open snapshot is kept, marked with its removal revision, in the delta and in every run a flush or merge writes from it, while any open snapshot predates that revision; current reads skip it and snapshot reads before its removal see it.

## Planned write maintenance

Every path that publishes a chunk state does the maintenance under the chunk's exclusive lock, before the write completes its producer bound, next to the coordinate index publication: SET BLOCK, DELETE BLOCK, SET CHUNK, conditional writes, transaction COMMIT, expiry and the area writes of #145.
A table without indexes checks one empty list per published chunk and does nothing else.
The component's `Replace` operation stores the complete entry set for a chunk in the delta. Current reads through the component use the delta before older runs. The caller supplies replacements and initiates flushing.

## Durability

A flush writes the delta as a run file with a temporary name in the index directory, syncs it, renames it and syncs the directory, then publishes a new index manifest the same way.
The manifest lists the runs and their checksums and records the table epoch; its atomic replacement is the only commit point of a flush or merge.
A failure after the manifest may have been replaced fails index reads and writes closed until the index is successfully reopened.
Generation allocation advances past the manifest and surviving runs, and writer recovery records any higher unlisted run generation in the synced manifest before deleting that run.
Runs and manifests are written in every durability mode; they are a cache of chunk state and never carry a write that its chunk lost.
A run may cover a chunk state that the chunk's WAL later loses in relaxed mode; recovery then finds a different revision for that chunk and rebuilds its entries.
Within one epoch and clock a revision is never reissued, because the store clock reserves ranges durably before issuing them, so an equal revision means the same chunk state.
The component rebuilds when a manifest's epoch differs from the supplied table epoch. The proposed table integration must account for a restore or clock rebuild invalidating the revision comparison.

## Recovery

Opening the index component loads its manifest and run chunk tables, then compares them against the caller's recovered chunk source.
An uncovered populated chunk or one with a different revision has its entries recomputed into the delta.
A previously populated chunk that is now empty or absent is marked as having no entries.
The comparison walks the source once and reads only populated chunks that need recomputing.
A missing, unreadable or mismatched manifest, a run whose digest, header, table identity or index identity does not match, or an index in state `building` is rebuilt from the chunk images; the schema version a run records does not decide this (see Build and drop).
A writer rebuild that produces a run publishes it with a `building` manifest before marking the index `ready`.
The open report gives the rebuild reason, if any, and counts the chunks recomputed to refresh stale layers.

## Build and drop

CREATE INDEX publishes the definition in the table manifest in state `building` and replies once the index is ready; when the statement timeout or CANCEL stops the statement first, it answers `INDEX_BUILDING name=...` and the build continues.
From publication on, every write maintains the index; the builder then walks the coordinate index and, under each chunk's shared lock, adds the chunk unless the delta already covers its current revision.
When the walk ends the builder flushes the delta and publishes state `ready` in the manifest.
A crash during a build leaves state `building`, and the next open builds again from the beginning.
DROP INDEX removes the definition from the table manifest first, then deletes the index directory; an index directory without a definition is deleted at open.
ALTER TABLE that drops, renames or changes the type of an indexed column is refused while the index exists, naming it; any other schema change keeps the index and records the new schema version in the next run.

## Reads

An index page seeks the chosen key ranges after `AFTER`, merges the layers in key order, skips entries of chunks a newer layer covers, and checks each candidate.
A page costs its rows and the candidates it discards, each a seek in up to 9 layers and a block read; it does not grow with the table.
Inside a transaction, a page reads candidates from the index and checks them at the snapshot; entries removed after the snapshot are kept with their removal revision in the delta and in the runs written from it (see Structure), within `--txn-history-bytes`; a snapshot that outlives that bound ends with CONFLICT reason=history_limit as other snapshot reads do.
A read-only open never writes or removes an index file.
It keeps the validated runs open even if the writer merges them, recomputes stale chunks into its own delta at open, and rebuilds in memory an index it cannot trust.
Refreshing from `chunkdb.snapshot.changes` before a page is part of the planned query integration.

## Commit groups

Until #136 activates commit groups, each chunk's index entries change in the same per-chunk or per-table commit as the chunk.
With commit groups, one group publishes several chunks and tables together: the group stages each member's index changes while it holds the members' locks and applies them all before the group's producer bound completes.
Recovery needs no change: a group is atomic in chunk state, and the index is recomputed from chunk state.
No index change is ever a group member, so a group's record and its durability do not change either.

## Backup, restore and verify

The table manifest and BACKUP have no secondary-index definitions. Copying definitions and rebuilding from restored chunk state are part of the proposed integration.
The component's verifier checks each run's checksums and order and compares current entries against the supplied chunk state. It is exercised directly by component tests.
The crash tests interrupt run publication, manifest publication, merge and rebuild and compare recovered entries with entries derived from a test chunk source.
The layer tests exercise retention and pruning across a supplied snapshot revision.
End-to-end coverage for table recovery, backup and restore, and indexed queries belongs to the planned table integration.

## Limits

The component caps keys at 256 bytes before encoding and merges around its eight-run bound. The proposed table and query limits are 16 indexes per table and 1024 rows per indexed GET BLOCKS page, subject to `--max-area-response-bytes`.
