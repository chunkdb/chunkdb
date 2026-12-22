# Replication apply

`APPLY $1` accepts commit, schema, collection, compaction and progress pushes for follower tables. `APPLY GROUP` commits the chunks of one source commit, on one follower or on every follower of a cross-table transaction, and `APPLY CATALOG $1` sets up the catalog (DESIGN-2.0 F3, #146 box 4).
The [feed reference](../reference/feed/apply.md#apply) describes the implemented push format.
[Replication feed](REPLICATION_FEED.md) describes the `WATCH t REPLICATION` sender (box 3).
The two-table mirror tests cover the table, group and catalog paths. The follower program comes after 2.0.

## Follower tables

A follower's store id is the primary's epoch, so DESCRIBE, GET CHUNK, SCAN CHUNKS and WATCH on the follower answer with the primary's epoch, revisions and versions.
Follower reads use stored producing revisions even when the primary reports a local name floor as its conditional-write token.
One data directory holds at most one table of an epoch, including tables that are fenced.
`CREATE TABLE f (...) WITH follower = 'epoch'` creates an empty follower at revision 0 for a primary with no commits or schema changes.
CREATE refuses an epoch already in use with INVALID_ARGUMENT `reason=epoch_in_use`.
A follower requires the `feed_slots` table feature because its WAL frames use the existing USER metadata field.
When the feature is disabled, CREATE refuses the follower with INVALID_ARGUMENT `reason=feature_disabled feature=feed_slots` and points to `ENABLE FEATURE 'feed_slots'`.

Table manifest option TLV 14, `follower`, holds the u64 base revision, which is 0 after CREATE and the source revision of the last applied schema version after that.
A build that does not know the option refuses to open the table, so it never writes to a follower.
DESCRIBE adds `follower: true` to `options`; the option cannot be set or changed by ALTER TABLE SET.

A follower refuses writes, ALTER TABLE column and check changes, COMPACT TOMBSTONES and CREATE SLOT with INVALID_ARGUMENT `reason=follower`.
MIGRATE applies the same refusal to ALTER TABLE and CREATE SLOT steps on a follower.
It serves reads, read-only transactions, WATCH, SCAN CHUNKS, DESCRIBE and SHOW TABLE STATS, and takes DROP TABLE, RENAME TO, SWAP TABLES and ALTER TABLE SET of its local options (durability, checkpoints, feed and slot limits).
Follower checkpoints keep empty chunks until the source's collection arrives.
BACKUP of the follower and RESTORE TABLE give a writable table with a new epoch and lineage pointing to the primary's epoch at the cut.
[PROMOTE TABLE](FAILOVER.md) ends follower mode under the existing table name and publishes a new epoch at the applied cut.

## APPLY

`APPLY $1` takes one RESP3 push of at most `--feed-buffer-bytes` and 1048576 values.
It needs REPLICATION; it is refused inside a transaction and on a `--read-only` server.
The target is the follower table whose epoch is the push's epoch; without one the reply is NO_TABLE.
The reply is `applied`, or `skipped` when the follower already holds the push.

- A `replication` push commits `form` and `rows` chunks together at the supplied revision, commit time and schema version.
- The optional tenth field `txn_tables` is null, a list containing only the name of the follower selected by epoch, or with a nonnull `txn` the transaction's `[source_table, epoch]` pairs.
- A `schema` push adds the next schema version, a `collect` push retires one empty chunk and a `compact` push drops old deletion identities. See [follower operations](#follower-operations).
- A `progress` push raises the follower's completed revision.
- Other push kinds, a non-null tag and a transaction with further tables are refused with INVALID_ARGUMENT.

The WAL frames and live WATCH pushes carry the supplied user.
The decoder bounds every length before allocating and refuses malformed pushes with INVALID_ARGUMENT.

## Sender requirements

- Exact values: `rows` entries and `chunk_row` carry each value as a bulk string in its [parameter encoding](../protocol/parameters.md#parameters), null for NULL, in schema order. A RESP3 double loses a NaN's sign and payload, and a follower must hold the primary's bytes; forms are exact already.
- The epoch in schema pushes: a REPLICATION watch's `schema` map carries `epoch`, so APPLY finds the table without a name.
- Every commit that took a revision, also one whose write changed no value, since its chunks took the revision as their version.
- `AFTER epoch 0` continues on a table that has no commit and no schema change, whatever its revision: a new table's clock starts at the directory's version floor, so its revision can be above 0 before its first commit.
- A seed from a backup resumes `AFTER epoch cut`, so a program starts the replication watch before BACKUP, which keeps the cut in the live history.
- A cross-table commit names its transaction in `txn` and all its changed tables in `txn_tables`, on every member's push.

## APPLY GROUP

`APPLY GROUP $1 [$2 ...]` accepts the commit that WATCH REPLICATION delivers in one push per changed table. A caller supplying several frames for one table must partition its chunks across them and include the complete set in one statement. The decoder shares its byte and value limits across the frames. For each table it requires one revision, commit time and schema version, and across all frames one user and transaction. It checks every chunk version and rejects repeated coordinates and empty chunk lists.

The receiver holds one lease and one apply lock per follower. With one follower the combined writes go to the same synced transaction as APPLY, and one intent covers all WAL frames. [Several followers](#cross-table-apply-group) share a directory decision. One feed event per follower carries the commit. Resending a group already at or below the completed revisions returns `skipped`.

## Durability and position

Every successful APPLY of a commit is durable in every mode and uses a transaction intent, including for one chunk.
APPLY takes a commit whatever the follower's transaction chunk limit, so a primary with a higher limit does not stop it.
The APPLYs of one table run one at a time, under a per-table apply lock, so the follower's durable state is always the primary's state at some revision.
APPLY reserves the incoming revision on disk before writing the intent and advances the live clock at the commit point.
The producer bound keeps the completed position below that revision until the changes are published.
A confirmed rollback leaves the completed position unchanged, so the same push can be retried.
On startup the follower's position is the highest revision recovered from the coordinate index or the base revision, whichever is higher.
The in-memory clock starts just above that position and uses the primary's revisions independently of the directory's version floor.
A position reached only by `progress` is not stored; after a restart the program resumes from DESCRIBE's revision and progress arrives again.
For the same reason slots on followers are refused in 2.0: a slot's durable frontier could pass a progress position that a restart loses.
A failure whose outcome is unknown answers OUTCOME_UNKNOWN, as for transactions; after RECOVER TABLE or a restart the program sends the push again, and APPLY skips it when it was applied.

## Follower operations

A `schema` push carries the source's complete block and chunk schema histories through its version, in the binary manifest encoding WATCH CATALOG uses for the same purpose. The readable `columns`, `checks` and `step` fields cannot rebuild every step exactly, for example the values of an earlier default.
The receiver requires the next version and a history that continues its own. Earlier checks match by name, because a later rename rewrites their text. It replaces the manifest once with both domains and the push's revision as the follower base, then reopens the store as ALTER TABLE does. The version and its revision are therefore durable together, and chunk files keep the schema version they name.
A version the follower already has, from a catalog seed or an earlier attempt, only moves the revision. A skipped version is SCHEMA_MISMATCH.
Options stay local. The source can drop or retype its expiry column only after clearing the option, so the follower clears its own when the column no longer fits.
A `collect` push runs the primary's empty-chunk checkpoint on the follower. The chunk must be empty at the version and commit time in the push. The tombstone is the durable step, the WAL and image go after it. A backup owns those files and the coordinate index while it links them, and it can wait for the table's leases, so APPLY releases its lease and locks, waits for the backup to link the table, and starts again. When a compaction already dropped the tombstone before a restart, the repeated push has nothing left to retire and only moves the revision.
A `compact` push runs COMPACT TOMBSTONES with the push's effective bound under exclusive table admission.
Neither stores its revision: after a restart the position returns to the last commit or schema revision, and the source sends the event again. Both are idempotent.
On the follower each event enters the table's own feeds at the source revision, so a mirror of the follower receives the bytes the source sent.
Planned `RESTORE TABLE t FROM 'backup' AS f FOLLOWER` would seed a follower at the backup cut with the primary's epoch, lineage, chunks, versions, tombstones and schema history, with slots left out.
That restore mode will also require the `feed_slots` table feature.

### Cross-table APPLY GROUP

APPLY GROUP takes the pushes of one source transaction as consecutive bulk parameters, one or more per written table. Each push carries the same source `txn` and the complete `txn_tables`. A program holds each table's stream at a group push until every member has arrived. See [group pushes](REPLICATION_FEED.md#group-pushes).
The receiver needs REPLICATION and resolves each follower by epoch. Before mutation it requires the same user, `txn` and `txn_tables` on all pushes, and a push for every declared epoch that this directory holds, fenced tables included. A push for an epoch without a table is NO_TABLE, a table that is not a follower is `reason=not_follower`, and schema disagreement is SCHEMA_MISMATCH.
A declared epoch without a push is accepted only when the directory holds no table of it. The source may have dropped the table before its part was delivered, and a mirror may leave a table out. Nothing can be split here then. The frames and feed still name the complete source set. A program that is behind on the catalog sends all pushes it has and receives NO_TABLE, so it does not lose a part silently.
A group whose members are all at or below their followers' completed revisions is `skipped`. A mixture is refused with `reason=group_position`, because a stream was forwarded past the group. Revisions can have gaps, so clients must preserve stream order.
Several followers commit through the directory's [synced transaction slot](../storage-format/transaction-intents.md#cross-table-decisions), which recovers every member together. The slot takes an ID of the follower directory, from the same counter as its local commits, and no request ID, so the retained local results stay as they are. The WAL frames keep the source ID and table list in their TXN TLV, and each table keeps its source revision, commit time and chunk versions.
Leases, apply locks and chunk locks are taken in epoch order. Every follower clock advances at the commit point while all producer bounds are held, so a snapshot vector never certifies a cut between the tables.
One remaining member uses the single-table intent and keeps the same TXN TLV.

## APPLY CATALOG

`APPLY CATALOG $1` takes one WATCH CATALOG push or progress push. It needs REPLICATION and an exclusive writer with `catalog_revision` and `catalog_apply`.
Table entries only:
- `create`: a follower of the entry's epoch with its columns, chunk columns, geometry, checks and options. A matching follower keeps its data and local options. A missing table above version 1 uses the descriptor's `block_schema` and `chunk_schema` manifest schema areas to seed its schema history.
- `drop`: drops the follower of that name (its `data` is null); skipped when the name holds no follower.
- A `drop` of a name and a `create` in the same event whose epoch is that follower's (RENAME TO) rename the follower; `alter` of two names that exchange epochs (SWAP TABLES) swaps them.
- An `alter` naming a new epoch can represent a drop and create combined into one refresh. An `alter` of a matching epoch leaves schema and options in place. The table stream owns schema changes.

Users, grants, slots and indexes stay local. Replay leaves local grants on their existing names and ignores the reserved legacy name `catalog`.
A follower made from a whole-catalog `create` is empty. A populated table whose replication watch requires a resync needs the planned follower backup seed.
The `snapshot` marker authorizes the receiver to reconcile table topology, including dropping followers whose epochs the snapshot omits. The current wire format pairs it with a true `whole` flag. Slot records may be temporarily absent. The sender uses `incomplete` for uncertain table topology and combines overlapping deltas after the in-flight decisions settle. Bootstrap and resync still require a single snapshot push within the receiver's frame and RESP value limits. Bounded snapshot parts remain follow-up work.
Before modifying names, the receiver checks geometry and equal-version column and CHECK descriptors at matching epochs. It refuses occupied filesystem destinations that the replay plan does not vacate.
The applied catalog position, epoch and revision, is stored in `data_dir/chunkdb.follow` by atomic replace with file and directory sync after the entries are applied. Topology admission excludes concurrent local name changes through publication. An exclusive writer syncs the parent directory on first loading an existing position after restart or after an error following replacement. A crash before publication leaves the earlier position and the completed operations can be replayed by matching names and epochs.
APPLY CATALOG answers `{epoch, revision}` and skips a push at or below the stored revision of the same epoch. SHOW APPLIED CATALOG returns the position under REPLICATION. SHOW STATUS reports it as `applied_catalog`. Send a complete snapshot for the initial position or a new epoch, and forward later pushes in stream order.

## Rights

REPLICATION, granted ON *, permits APPLY, APPLY GROUP and APPLY CATALOG without table rights. The engine checks the right before retaining the parameters and again at execution.
CREATE TABLE ... WITH follower needs both REPLICATION and the regular CREATE TABLE rights.
HELLO advertises `replication_apply`, `replication_apply_group`, `replication_apply_tables` for several followers and `replication_apply_maintenance` for schema, collection and compaction pushes.

## Costs

Ordinary tables: statement admission checks one flag of the table it already holds; a measurement window covers this.
Each APPLY of a commit syncs the transaction intent and each written WAL, including for one chunk.
APPLY CATALOG serializes upstream position updates, takes existing DDL locks for name changes and syncs the position file and its directory. Plain table reads and writes take no additional locks, allocations or filesystem calls.

## Tests

The engine tests use synthetic commit and progress pushes and check commit identity, retry after rollback, epoch uniqueness and restart position.
The crash cases cover each durability mode with a commit larger than the follower's transaction chunk limit.
Catalog tests use synthetic WATCH CATALOG pushes to test creation, name changes, drops, progress, rights and refusals. Catalog crash cases restart after a partial event, after all its table changes and after the new position is stored.
The two-table mirror test (box 5) forwards real WATCH CATALOG pushes for creation with schema history and rename. Each transaction reads one table and writes two chunks of the other. The test passes WATCH REPLICATION frames directly to APPLY and APPLY GROUP, compares ordinary change frames byte for byte, and checks replication identities, whole forms, schemas, positions and SCAN CHUNKS SINCE data. The follower reopens at its saved positions and applies writes, an explicit deletion and an expiry commit queued while it was closed.
The cross-table mirror test forwards both streams of transactions that write both tables, ALTER on a populated table, expiry, collection, compaction, a rename, a DROP with an undelivered part and follower restarts. It compares SCAN CHUNKS SINCE data, schemas, revisions and tombstone counts, and expects the follower's own replication and ordinary pushes to equal the source's byte for byte. Crash cases stop a two-table APPLY GROUP at every step in relaxed and synced modes. Further cases collect while a backup holds the follower's files, repeat a collection and a compaction after a restart, and send one schema push over two connections.
