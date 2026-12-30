# Secondary indexes

The server implements this design. The user pages are [secondary indexes](../reference/tables/secondary-indexes.md) and [value lookups](../reference/blocks/block-value-lookups.md).

A secondary index finds blocks by the value of one block column without reading every chunk.
The internal component implements key encoding, files, layers, recovery and verification against a caller-supplied chunk source.
Fixed-width and prefix indexes support current-state queries, transaction snapshots and validated read-only views.
Chunk state stays the only source of truth: an index is derived data, every index candidate is checked against the chunk, and a lost or damaged index is rebuilt from chunk state.

## Statements

`CREATE INDEX [IF NOT EXISTS] name ON t (column [PREFIX n])` and `DROP INDEX [IF EXISTS] name ON t` need ADMIN on the table.
An administrator with ADMIN on `*` enables `secondary_indexes` for the directory before creating an index.
An index covers one block column. A fixed-width key is at most 256 bytes. Text and bytes columns require `PREFIX n` with `1 <= n <= 256`. A table holds at most 16 indexes, each named by a unique lowercase identifier of at most 63 bytes.

DESCRIBE and WATCH CATALOG show committed definitions as `indexes: [{name, column, prefix, state}]`. The prefix is an integer for text and bytes and null for fixed-width columns. Committed entries show state `ready`. Outside transactions DESCRIBE also shows an active build with state `building`, `chunks_done` and `chunks_total`. HELLO advertises `secondary_indexes`.

The value lookup is `GET BLOCKS FROM t WHERE condition [COLUMNS ...] [LIMIT n] [AFTER 'cursor'] [ALLOW SCAN]`.

It returns `{rows, more, after}` with one `[x, y(, z), values...]` row per matching block on the page. The rectangular form returns chunk forms and pages by coordinate.

## Index selection

Top-level AND conjuncts are considered in written order. The first usable comparison of an indexed block column with a literal or bound parameter selects the index. Equality, ordered comparisons, BETWEEN and IN contribute key ranges. Bits support equality, IN and IS NOT NULL. IS NOT NULL can use a non-float index because it contains every non-NULL value. NULL and NaN comparisons have no matches in these ranges. The key bounds use the condition's planned values, including f32 literal rounding. A condition with arithmetic that can raise row-dependent errors uses a scan, so an index cannot skip such errors.
The whole condition is checked against authoritative chunk state for every surviving candidate.
Text and bytes use the truncated, bytewise key to find candidates. A strict comparison keeps the boundary key when the operand is at least as long as the prefix. The planner can intersect same-index bounds in a top-level AND, and the full-value condition decides which rows match at either boundary.

A rectangular selector covering at most 16 chunks uses a coordinate scan. Connections opt into explicit scan admission for larger rectangular filters with HELLO option `block_value_lookup=true`. Selectorless filters always require ALLOW SCAN if they cannot use an index. Rectangular LIMIT continues to count requested cells.
Transactions can use current index entries to narrow a snapshot page. Read-only processes can use validated manifest-listed runs for a stable on-disk cut. A missing or unusable index is reported as `INVALID_ARGUMENT reason=no_index` or `reason=index_unavailable`, respectively, when a scan would require permission.
When a selected index is unavailable, ALLOW SCAN permits a fallback before the first indexed page. An indexed continuation requires the same slot, column and prefix length. A transactional continuation can switch to a scan with ALLOW SCAN when its candidate budget is exhausted because both plans already use coordinate order.
EXPLAIN runs the read up to this decision and reports it. The bounds of a fixed-width index decide the conjunct they come from exactly, so the report leaves only the other conjuncts as residual. A prefix index decides none.

## Keys and order

An entry is `(key, chunk coordinates, block index)`; entries sort by key bytes, then coordinates ascending by x, y, z, then block index.
Current-state table-wide index pages follow that order. Scans and transaction pages follow chunk coordinate and local block order. The opaque, quoted AFTER cursor records the plan and last position examined, so a page can advance even when it returns no rows. A transaction's indexed cursor carries the index identity and coordinate position without a key.

Unsigned integers are big-endian at their width; signed integers flip the sign bit, then big-endian.
Floats map -0 to +0, then flip the sign bit of a positive value or every bit of a negative one, so key order is numeric order; NaN has no entry.
bool is one byte; bits(N) is its packed bytes.
Text and bytes are their bytes with 0x00 written as 0x00 0xFF and the value ended by 0x00 0x00, so a shorter value sorts first and the coordinates that follow cannot change value order; text compares bytewise as in conditions.
With `PREFIX n` the key encodes up to the first n bytes and is padded with zero bytes after the terminator to `2n + 2` bytes. A prefix can end inside a UTF-8 character. The value itself is compared when the candidate is checked.
A value longer than its prefix still has one entry; values sharing a prefix sort by coordinates.

## Structure

The component keeps a resident delta in one map keyed by chunk coordinates, or uses a committed unlisted run, in addition to up to 8 immutable runs listed in its manifest, newest first.
A run holds its entries sorted, and a chunk table: every chunk the run covers with the revision whose state produced its entries.
A chunk's entries come from the newest layer that covers it, the delta included; older layers' entries for that chunk are ignored when read and dropped when runs merge.
The delta covers each chunk written since the newest run was published: the chunk's full entry set, ordered, with its revision.
An in-memory map from chunk coordinates to the newest covering layer serves both reads and maintenance; it costs about 32 bytes per covered chunk.
Runs merge when there are more than 8, or when the delta's entries reach a quarter of the base run's; a merge writes one run and drops the inputs.

## Write maintenance

SET BLOCK, DELETE BLOCK, SET CHUNK, area writes, SET CHUNKS, conditional writes, transaction COMMIT, expiry, and APPLY prepare a complete replacement entry set per changed chunk and index before the durability decision.
They publish the prepared replacements before finishing their producer bounds, while their chunk locks still hold, next to coordinate index publication. The component's `Replace` operation stores a complete replacement in the delta, which takes precedence over older runs. Area writes use the same mutation paths.
A COMMIT that writes several tables stages the replacements of every member before its directory decision and publishes them with the member tables.
A mutation on a table without indexes checks one empty pointer and uses the resulting flush selection at its inline checkpoint. Independently entered checkpoints check for indexes themselves.
An indexed write uses each key's width and the number of present blocks to reserve resident staging bytes before encoding. For nullable prefix columns it counts the indexed column's VARS entries to size the reservation and entry vector. It takes per-table admission before chunk locks so WAL stream admission can evict another chunk's cached stream. The gate serializes indexed mutations through their WAL decision and replacement publication. Checkpoints use the independent layer lock.

The writer flushes resident deltas when their estimated bytes plus a reservation reach 64 MiB per table. If one mutation's reservation reaches that limit on its own, it sorts keys in batches, merges temporary files two at a time and streams one unlisted run per index. Chunk rows and large block indexes also stream. After the WAL decision those runs form the newest layer in memory. By the next indexed mutation or a checkpoint, the writer lists the runs in their manifests and installs their coverage.
The limit counts resident delta and staging storage. Existing coverage maps, checkpoint and merge workspace, and the chunk states being written are additional. Writer recovery and private rebuilds apply the same estimate per index before encoding a chunk. A prefix index budgets its padded key width and reads VARS entries in place when encoding a chunk.
Coverage records identify runs by stable generation. Ordinary flushes update coverage only for replaced chunks. A merge still scans existing coverage and effective entries and can hold the table's layer lock while it rewrites the whole index.
Cache eviction on a request thread leaves replayable WAL for indexed victims. A bounded maintenance queue can reload and checkpoint the evicted chunk.

## Durability

A flush writes the delta as a run file with a temporary name in the index directory, syncs it, renames it and syncs the directory, then publishes a new index manifest the same way.
The manifest lists the runs and their checksums and records the table epoch; its atomic replacement is the only commit point of a flush or merge.
A failure after the manifest may have been replaced fails index reads and writes closed until the index is successfully reopened.
The writer brackets a serving index's manifest replacement through directory sync in the table's snapshot generation. A replacement that may be visible without confirmation leaves the generation unresolved. Writer recovery syncs and validates the indexes before publishing a stable generation. An index-only bracket leaves coordinate change history intact.
Generation allocation advances past the manifest and surviving runs, and writer recovery records any higher unlisted run generation in the synced manifest before deleting that run.
Runs and manifests are written in every durability mode; they are a cache of chunk state and never carry a write that its chunk lost.
A rejected staged mutation removes its unlisted runs. After a crash, writer startup discards unlisted runs and private sort files and derives missing index entries from recovered chunk state.
A run may cover a chunk state that the chunk's WAL later loses in relaxed mode; recovery then finds a different revision for that chunk and rebuilds its entries.
Within one epoch and clock a revision is never reissued, because the store clock reserves ranges durably before issuing them, so an equal revision means the same chunk state.
The component rebuilds when a manifest's epoch differs from the supplied table epoch. A restored table uses a new epoch, and rebuilding the version clock removes the affected index manifests before issuing a new revision ceiling.
SWAP TABLES moves each table's index files with its epoch. FLUSH WAL syncs the chunk WAL. The next open repairs index coverage of recovered WAL-only revisions.

## Recovery

Opening the index component loads its manifest and run chunk tables, then compares them against the caller's recovered chunk source.
A writer preserves a slot directory with an invalid owner and records a replacement location for its index id. If the replacement cannot be opened or rebuilt, the catalog fences that table.
An uncovered populated chunk or one with a different revision has its entries recomputed into the delta.
A previously populated chunk that is now empty or absent is marked as having no entries.
The comparison walks the source once and reads only populated chunks that need recomputing.
A missing, unreadable or mismatched manifest, a run whose digest, header, table identity or index identity does not match, or an index in state `building` is rebuilt from recovered chunk state. A run with an invalid prefix key also triggers a rebuild. The schema version a run records does not decide this.
A writer rebuild that produces a run publishes it with a `building` manifest before marking the index `ready`.
The open report gives the rebuild reason, if any, and counts the chunks recomputed to refresh stale layers.

## Build and drop

The server runs one CREATE INDEX on a dedicated worker and holds at most one waiting request. The I/O thread tracks the request for CANCEL, KILL, and statement deadlines and sends its reply in connection order. When the waiting slot is full, the server returns BUSY with `reason=index_build_capacity`.
CREATE INDEX prepares a capture layer in the owned slot. With ordinary table admission paused it adds that layer to write maintenance and records the highest existing chunk identity. The worker pins the store against reopening and walks through that identity in pages of at most 256 coordinate nodes. The coordinate lock covers each page copy. The worker uses the normal chunk cache, loading cold images and replaying WAL as needed, and copies presence and either fixed payload or VARS under one shared chunk lock at a time. Cache admission and WAL replay check the build stop token. Resident chunk state includes acknowledged writes still in a WAL batch. The chunk copy is bounded by the table geometry, the fixed payload and VARS format limits, and the VARS entry offsets. Key encoding, sorting, merging, and streamed output run outside the scan's chunk and coordinate locks.
Every mutation after capture starts stages a complete replacement for its changed chunks, including empty replacements. The scanner can therefore use the state it finds at each coordinate. Writes to coordinates before its cursor or beyond the upper bound are covered by capture, and replacements shadow the scanner's entire version of a chunk. Capture has a separate cumulative 64 MiB staging estimate that charges each published replacement, including repeats of a coordinate. If another replacement would reach the budget, the server cancels the build and continues the chunk operation. Checkpoints flush captured replacements into at most seven runs. A checkpoint that would need another one merges them into one, as for a ready index, but never more than the budget. Capture stages no oversized runs. Ready indexes keep their existing 64 MiB staging budget and merge behavior. The scanner has a separate 64 MiB staging estimate, bounded spill streams, one chunk copy, and coverage metadata proportional to the identities it visits.
The worker compacts its private workspace and exports one base run at the reserved oldest generation. At the cut, exclusive admission drains active leases, local maintenance, and in-flight cross-table eviction checkpoints before testing health. Catalog health reads use a store-level atomic flag that outlives the layer owner. Publication switches the capture to ready-index failure handling under the layer mutex, moves the coverage map into the live index, and adds at most one run reference. The later ordinary index merge joins the capture and base coverage maps. The cut performs no chunk scan, replay, cache reopen, or table-sized map copy. The layer manifest and then the table manifest are synced before the definition becomes available. The scanner reports progress through DESCRIBE and the waiting connection's SHOW CONNECTIONS entry.
DROP INDEX requests cancellation of a matching build and waits for cleanup. CREATE INDEX checks cancellation in its scan, merge, and output, and at the table manifest decision. A writer restart discards an unpublished build and reconciles a published index against recovered chunk revisions. A store reopen that wins admission before publication supersedes the private build.
DROP INDEX of a ready definition syncs the removal from the table manifest first, then deletes the index directory if its checked owner matches the table epoch and index id. A writer also uses the owner record to identify orphan directories.
An indeterminate manifest sync fences the table and holds its catalog revision unsettled. Index DDL refreshes the catalog under the table’s DDL gate so successive index changes are observed in order.
ALTER TABLE that drops, renames or changes the type of an indexed column is refused while the index exists, naming it. Other schema changes keep the index.

## Replication groups

In a [replication group](SYNCHRONOUS_WRITES.md#index-definitions) the log gets an index only when the members have built it. If the log took the definition first, every member would hold up the later writes of the table for the whole scan.

1. The leader checks CREATE INDEX, picks the index ID, begins its capture and its scan, and offers the definition to every connected member with [REPLICATION PREPARE](../protocol/replication-group.md#index-offers). It repeats the offer at each heartbeat, and the answer says how far the member is.
2. A member waits until its directory has `secondary_indexes` and its table has every write and every change of columns and indexes that the leader's table had at the start of the capture. Then it begins the same capture and scan. Its thread for the log goes on, so writes reach all tables meanwhile.
3. The leader waits until its own build, those of a quorum and those of all members that follow it are ready. A member follows if it is connected and has confirmed a position within 1,024 entries of the commit index, with or without a vote. A member that stops following is not waited for.
4. Then the leader takes its turn among the changes of the log, closes the table for the cut and stages the definition. Each member makes the cut at the same entry with the build that it has.

If one build fails, for example on a full disk or at the capture limit, the statement is refused and no member gets the index. The capture on every member has to last until the slowest one is ready. A member forgets an offered build when it has applied the start of a later term, at a restart, and when the leader has not asked for it during ten seconds. In the last case it first applies all entries that its log has by then. So it keeps a build whose definition is in its log already. An offer for the same table takes the place of the one before, as soon as the table has everything that the new one needs.

A member without a build for a definition in its log scans at that entry. Reads go on, and later entries wait after the first one of this table. A voter in this state waits 6 seconds longer before it campaigns, because as the leader it could take no write before the end of its scan.

An index of a sharded table is one build for each part. The leader offers all of them at once, before it captures the first part, and every member scans its parts one after another. The leader waits until all builds of a member are ready. A capture has its own limit and takes its bytes from one budget of 256 MiB that all parts of the statement share on this member. A part that reaches a limit while it waits for the others is built again alone, up to four builds for each part, and the others stay. If a build ends for any other reason, the others go with it. A part that a change closes meanwhile is built again, and the other builds stay. The index ID comes from the definition of the table, so it is the same in every part and in every group.

The publication is a change of the [definition](SYNCHRONOUS_WRITES.md#ranges), one entry for all parts. Each member closes its parts, writes the captured changes of each build and its base as finished index files, replaces the manifests and opens the parts again. The open compares the revision of each chunk with the one in the index and reads only chunks that differ. A restart before the manifest has the index removes these files, and the redo scans.

On the leader, other changes of the table are refused with `index_build_in_progress` while its index is being built. DROP INDEX of that name and DROP TABLE end the build. A member that applies an entry which closes the table ends its own build first, and so does the installation of a directory. The build begins again after the change or on the new table, so an earlier rename or `ENABLE FEATURE` that the member still had to apply is no failure.

## Query reads

Fixed-width column runs and prefix runs have a constant entry width and a fixed number of entries per full data block. A seek binary-searches the first entries in checksum-verified data blocks. A page merges the runs with a bounded set of residents from the delta, skipping entries shadowed by newer committed resident or listed layers. It rechecks candidates from an unlisted run and the layers it may shadow against the authoritative value. Candidate discovery copies bounded positions and records the publication counter under the layer lock. Candidate rechecks hold neither the layer lock nor mutation admission. Before a reply is admitted, a short acquisition of mutation admission validates the counter. A publication anywhere in the table invalidates the page, including an insertion that was absent from the copied candidates. The server returns BUSY, without retrying the statement internally.

A value page examines up to 4096 index positions with up to 64 chunk reads, or up to 4096 block slots across 64 chunks on a scan. If the first row fits without a cursor, bounded lookahead can establish that the page is terminal. A rectangular plan bounds equality and IN seeks by the first and last coordinates of the requested page, including AFTER. It filters chunk and block coordinates within those bounds against the rectangle, examines at most 16,384 positions and admits at most 4096 positions and 64 index candidate chunks, including in transactions. A plan that exceeds those bounds needs ALLOW SCAN or returns `INVALID_ARGUMENT reason=index_candidate_limit`. Reply admission covers the candidate buffers and chunk and expression working memory. Index resource exhaustion returns BUSY. Missing or invalid run data discards the indexed page. A writer requires recovery. A reader can use an authorized first-page scan when chunk state is readable.

### Transaction pages

The planner waits for writes included in the snapshot and uses the same coordinate page as the transaction scan. That page includes coordinates populated now or changed since the snapshot. Table-wide lookups merge a bounded page of coordinates from both kinds of staged writes with that page. Rectangles visit the requested cells and apply the same staged overlays as the scan.
Under the layer lock, the planner collects candidate block positions and their covering chunk revisions, including coverage in a committed unlisted run. After releasing the lock, it reads at the transaction's revision and evaluates the full predicate on the candidates. It can narrow a chunk only when coverage matches the producing revision of the snapshot state and the transaction has no staged changes to that chunk. It evaluates the authoritative view directly for a different or unknown producing revision. The staged view includes the transaction's inserts, edits and deletes. Later writers can remove an old key from the index without hiding it from the snapshot. Matching producing revisions bind the candidate sets to the visible chunk state even if writers publish other changes during the page.
Table-wide pages keep the scan's order, slot and chunk limits, and read dependencies. A seek that cannot finish within 16,384 examined positions and 4096 candidates requires ALLOW SCAN. This fallback issues scan cursors. Rectangles also enforce their index candidate-chunk limit, while historical and staged chunk reads follow the requested rectangular cell bound. Read-write transactions keep the same whole-chunk dependencies as the scan. READ ONLY transactions keep no read set.

### Read-only refresh

A read-only process opens and pins the owned slot's manifest-listed runs after checking their identity, extents and checksums. It admits an index only if the effective covered revisions exactly match all written coordinates in the recovered coordinate index, including retained empty revisions. It also rechecks every candidate against the chunk. A stale or leading run can therefore never introduce a row or hide a match.
Initial admission or a new index manifest checks all coordinate identities. When the manifest is unchanged and the live writer's `chunkdb.snapshot.changes` history still covers the previous admitted cut, it checks only the changed coordinates. Missing history or a writer restart requires a full check. The reader must observe the same stable writer session and generation through admission and candidate recheck. An overlapping publication returns BUSY with `reason=index_changed`.
Warm admission checks that every listed path still names its validated file. An atomic replacement forces revalidation even when the manifest bytes are unchanged. A run I/O failure makes the reader's cached layers unavailable. Resource exhaustion remains retryable.
The process shares a 64 MiB estimated budget for read-only coverage and load workspace and a budget of up to 16 handles for pinned runs and file probes. The descriptor budget preserves the ordinary file reserve on POSIX. Admission reserves coverage space before allocation, evicts idle entries in least-recently-used order and retires entries when their definitions disappear. Active lookups keep their reservations until they release the layers.
The reader checks for a new persisted manifest on each indexed request, so a checkpoint can make a previously stale index usable without reopening the reader. Behind or invalid coverage requires ALLOW SCAN from the first page, and an indexed continuation requires the usable index again. The reader uses the index definitions from its open table and checks the selected definition against the on-disk table manifest. It never builds, repairs or removes index files.

## Commit groups

An ordinary shared-log write and its index changes follow the same redo group decision. A multi-chunk COMMIT or APPLY of one table uses one transaction intent. The writer stages each changed chunk's replacement for every index before the decision and publishes them together under the table's layer lock after it. The index has no independent commit record. Recovery resolves the chunk writes before comparing index coverage with the recovered revisions.

A COMMIT over several tables, and an APPLY GROUP into several followers, stage the replacements of every table under all member locks before the [directory decision](../storage-format/transaction-intents.md#cross-table-decisions). Once every member has its native frame, the writer publishes each table's replacements with its chunks, before it completes the group's producer bounds. Startup settles the decision before any table opens, so each index recovers from chunks that already hold all of the group or none of it.

## Backup, restore and verify

BACKUP copies index definitions with the table manifest. A restored table builds its indexes at open.
`chunkdb_verify` checks each run's checksums and order and compares ordered entry digests with recovered chunk state where the revisions match. It keeps a digest per chunk and encodes expected keys one chunk at a time. For a prefix index it sorts views of the expected prefixes and encodes one key at a time.
It requires persisted coverage of checkpoint images and retained deletion boundaries. WAL-only revisions with stale or missing coverage are checked by replay. Empty chunk covers keep the producing revision, and a run that leads a checkpoint can demonstrate coverage. A missing index manifest is rebuildable.

## Limits

Indexes per table: 16.
Key: 256 bytes before encoding, with up to 514 bytes per encoded prefix key.
Estimated delta flush threshold: 67108864 bytes per table.
Runs per index: 8 before a merge.
Selectorless GET BLOCKS: LIMIT up to 1024 rows, and the reply within `--max-area-response-bytes`.
