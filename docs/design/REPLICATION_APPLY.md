# Replication apply

`APPLY $1` accepts single-table commit and progress pushes for follower tables. `APPLY GROUP` commits a group of chunks at one table revision and `APPLY CATALOG $1` sets up the catalog (DESIGN-2.0 F3, #146 box 4).
The [feed reference](../reference/feed/apply.md#apply) describes the implemented push format.
[Replication feed](REPLICATION_FEED.md) describes the `WATCH t REPLICATION` sender (box 3).
The two-table mirror test covers the single-table and catalog paths. The follower program comes after 2.0.

## Follower tables

A follower's store id is the primary's epoch, so DESCRIBE, GET CHUNK, SCAN CHUNKS and WATCH on the follower answer with the primary's epoch, revisions and versions.
Follower reads use stored producing revisions even when the primary reports a local name floor as its conditional-write token.
One data directory holds at most one table of an epoch, including tables that are fenced.
`CREATE TABLE f (...) WITH follower = 'epoch'` creates an empty follower at revision 0 for a primary with no commits or schema changes.
CREATE refuses an epoch already in use with INVALID_ARGUMENT `reason=epoch_in_use`.
A follower requires the `feed_slots` table feature because its WAL frames use the existing USER metadata field.
When the feature is disabled, CREATE refuses the follower with INVALID_ARGUMENT `reason=feature_disabled feature=feed_slots` and points to `ENABLE FEATURE 'feed_slots'`.

Table manifest option TLV 14, `follower`, holds the u64 base revision, which is 0 after CREATE.
A build that does not know the option refuses to open the table, so it never writes to a follower.
DESCRIBE adds `follower: true` to `options`; the option cannot be set or changed by ALTER TABLE SET.

A follower refuses writes, ALTER TABLE column and check changes, COMPACT TOMBSTONES and CREATE SLOT with INVALID_ARGUMENT `reason=follower`.
MIGRATE applies the same refusal to ALTER TABLE and CREATE SLOT steps on a follower.
It serves reads, read-only transactions, WATCH, SCAN CHUNKS, DESCRIBE and SHOW TABLE STATS, and takes DROP TABLE, RENAME TO, SWAP TABLES and ALTER TABLE SET of its local options (durability, checkpoints, feed and slot limits).
Follower checkpoints keep empty chunks.
BACKUP of the follower and RESTORE TABLE give a writable table with a new epoch and lineage pointing to the primary's epoch at the cut.
[PROMOTE TABLE](FAILOVER.md) ends follower mode under the existing table name and publishes a new epoch at the applied cut.

## APPLY

`APPLY $1` takes one RESP3 push of at most `--feed-buffer-bytes` and 1048576 values.
It needs REPLICATION; it is refused inside a transaction and on a `--read-only` server.
The target is the follower table whose epoch is the push's epoch; without one the reply is NO_TABLE.
The reply is `applied`, or `skipped` when the follower already holds the push.

- A `replication` push commits `form` and `rows` chunks together at the supplied revision, commit time and schema version.
- The optional tenth field `txn_tables` is null or a list containing only the name of the follower selected by epoch.
- A `progress` push raises the follower's completed revision.
- Other push kinds and non-null tag or transaction fields are refused with INVALID_ARGUMENT.

The WAL frames and live WATCH pushes carry the supplied user.
The decoder bounds every length before allocating and refuses malformed pushes with INVALID_ARGUMENT.

## Sender requirements

- Exact values: `rows` entries and `chunk_row` carry each value as a bulk string in its [parameter encoding](../protocol/parameters.md#parameters), null for NULL, in schema order. A RESP3 double loses a NaN's sign and payload, and a follower must hold the primary's bytes; forms are exact already.
- The epoch in schema pushes: a REPLICATION watch's `schema` map carries `epoch`, so APPLY finds the table without a name.
- Every commit that took a revision, also one whose write changed no value, since its chunks took the revision as their version.
- `AFTER epoch 0` continues on a table that has no commit and no schema change, whatever its revision: a new table's clock starts at the directory's version floor, so its revision can be above 0 before its first commit.
- A seed from a backup resumes `AFTER epoch cut`, so a program starts the replication watch before BACKUP, which keeps the cut in the live history.
- Cross-table replication will need `txn` to identify a transaction and `txn_tables` to list its members.

## APPLY GROUP

`APPLY GROUP $1 [$2 ...]` accepts the single-table commit that WATCH REPLICATION delivers in one push. A caller supplying several frames must partition that same commit's chunks across them and include the complete set in one statement. The decoder shares its byte and value limits across the frames. It requires one epoch, revision, commit time, user and schema version, checks every chunk version and rejects repeated coordinates and empty chunk lists.

The receiver holds one lease and one apply lock and passes the combined writes to the same synced transaction as APPLY. One intent covers all WAL frames and one feed event carries the commit. Resending a group already at or below the completed revision returns `skipped`. No directory commit group is created. Progress, non-null transaction IDs and writes spanning epochs are refused.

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

## Planned follower operations

Planned single-table pushes will carry schema changes, checkpoint collection and tombstone compaction.
Planned `RESTORE TABLE t FROM 'backup' AS f FOLLOWER` would seed a follower at the backup cut with the primary's epoch, lineage, chunks, versions, tombstones and schema history, with slots left out.
That restore mode will also require the `feed_slots` table feature.

### Cross-table APPLY GROUP (planned)

Cross-table writes and their recovery depend on #136. The planned extension takes one bulk parameter per written table. Each push carries the same source `txn` and the complete `txn_tables` list of `[source_table, epoch]` pairs. A program holds each table's stream at a group push until every member has arrived. See [group pushes](REPLICATION_FEED.md#group-pushes-planned).

The receiver needs REPLICATION and resolves each follower by epoch. Before mutation it requires identical descriptors on all pushes and exact set equality between the declared epochs and the distinct member frame epochs. Missing followers for declared epochs use NO_TABLE, non-followers use INVALID_ARGUMENT `reason=not_follower`, and schema disagreement uses SCHEMA_MISMATCH. An incomplete or inconsistent set, or a member at or below its follower's completed revision, uses INVALID_ARGUMENT. Revisions can have gaps, so clients must preserve stream order.

The directory commit group must take locks in one order, publish and recover every member together in the strongest mode of its tables, and preserve each source revision and chunk version along with the source `txn`.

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
HELLO advertises `replication_apply` and `replication_apply_group`.

## Costs

Ordinary tables: statement admission checks one flag of the table it already holds; a measurement window covers this.
Each APPLY of a commit syncs the transaction intent and each written WAL, including for one chunk.
APPLY CATALOG serializes upstream position updates, takes existing DDL locks for name changes and syncs the position file and its directory. Plain table reads and writes take no additional locks, allocations or filesystem calls.

## Tests

The engine tests use synthetic commit and progress pushes and check commit identity, retry after rollback, epoch uniqueness and restart position.
The crash cases cover each durability mode with a commit larger than the follower's transaction chunk limit.
Catalog tests use synthetic WATCH CATALOG pushes to test creation, name changes, drops, progress, rights and refusals. Catalog crash cases restart after a partial event, after all its table changes and after the new position is stored.
The two-table mirror test (box 5) forwards real WATCH CATALOG pushes for creation with schema history and rename. Each transaction reads one table and writes two chunks of the other. The test passes WATCH REPLICATION frames directly to APPLY and APPLY GROUP, compares ordinary change frames byte for byte, and checks replication identities, whole forms, schemas, positions and SCAN CHUNKS SINCE data. The follower reopens at its saved positions and applies writes, an explicit deletion and an expiry commit queued while it was closed.
Transactions that write both tables need live groups and recovery (#136). Full schema and collection comparison also needs APPLY support for `schema` and `collect` pushes.
