# Drop, swap, and rename tables

DROP TABLE deletes its data, durable slots, and table-specific grants together: after a crash either the table and its grants remain or neither does, and a table created later under the name gets none of them.
It waits for a running backup to pin its tables and save their grants, so a backup holds the table with its grants or neither.
DROP TABLE, SWAP TABLES and RENAME TO wait for a COMMIT that holds a lease on an affected table. If they change a table before COMMIT acquires its leases, a transaction that used that table gets `CONFLICT reason=table_changed`. See [Transaction statements](../transactions/transaction-statements.md).

SWAP TABLES exchanges two tables' names. Data, epochs, lineage and durable slots stay with their tables, and grants stay with the names.
It waits for running statements and backups on both tables and makes their acknowledged writes durable first.
CANCEL, KILL CONNECTION or a statement timeout can stop it before it commits to the exchange, and both tables then keep their names.
Watches of either table end with INTERNAL `watched table was swapped; watch it again`.
A consumer that watches the name again sees another epoch, so it resumes by [lineage](../../CHANGE_FEED.md) or rebuilds.
Each slot of either table is then reached by another name, so its next watch without AFTER starts with resync.
On Windows, and in a [replication group](../server/replication-group.md#take-writes-with-a-quorum) whose file system has no directory exchange, a restart finishes an interrupted swap recorded on disk before serving either name.
A member of a replication group refuses RECOVER TABLE. If a swap or a rename fails there after the group has decided it, the member stops taking part, and its restart finishes the change. The rest of this page describes standalone servers where it names RECOVER TABLE.
If a swap fails and fences both names, RECOVER TABLE on either name finishes any pending swap and opens that name. Recover the other name separately or restart the writer.
If only one name stays fenced after the exchange, run RECOVER TABLE for that name.
Each ordinary table records the name floor, a version above every chunk version either name gave before; its chunks written before the swap report it as their version, and its later writes get higher versions.
An IF VERSION write with a version read before the swap is therefore refused with VERSION_MISMATCH, even where a chunk of the other table had the same number; read the chunk again to get the floor, which IF VERSION accepts.
Follower tables continue to report their primary's revisions.

RENAME TO gives a table a new name in one atomic step; data, epoch, lineage and durable slots stay with the table, and the grants on its name move to the new name; prefix and `*` grants stay as they are.
A user with grants on both names keeps the higher right; the old name keeps no grants and is free for a new table.
An ordinary renamed table records the name floor as SWAP TABLES does, above every version a table dropped under the new name gave, and a new ordinary table of the old name starts above the renamed table's versions.
An IF VERSION write with a version read from an earlier table of the name is refused; read the chunk again first.
Revisions used as positions keep their stored values after SWAP TABLES, RENAME TO and RESTORE TABLE: SCAN CHUNKS SINCE, feed and slot positions, lineage fork revisions and the catalog revision.
It waits for running statements and backups on the table and makes their acknowledged writes durable first.
CANCEL, KILL CONNECTION or a statement timeout can stop it before it commits to the new name.
A transaction that used the table reports `CONFLICT reason=table_changed` if RENAME wins admission before its COMMIT. An admitted COMMIT keeps its leases until it returns.
Watches end with INTERNAL `watched table was renamed; watch it again`.
A consumer watches the new name and resumes in the same epoch; slots keep their positions.
GRANT and REVOKE wait for a running RENAME TO, so each applies before or after it.
A crash during RENAME TO leaves the table under one of the two names, with the grants on that name only.
A failure to make the rename durable fences both names until RECOVER TABLE of each; when grants move with the table, the server instead refuses catalog statements until a restart, which keeps the grants with whichever name the table then has.
A failure to open the renamed table fences the new name until RECOVER TABLE; the old name is free and keeps no grants.
RENAME TO is not taken inside [MIGRATE](../migrations/migrate.md).

SWAP TABLES, ALTER TABLE ... RENAME TO or RESTORE TABLE can invalidate earlier versions even if the statement fails, so read the chunk again before retrying a conditional write.

DROP TABLE and RENAME TO update grants in an existing users file even when the server runs with `--auth none`.
If the users file would grow past its 64 MiB limit, the statement is refused and the table keeps its name and grants.

On a server that receives [APPLY CATALOG](../feed/apply.md#apply-catalog), a drop or rename it applies leaves the grants of that server on their names.

[Table reference index](../TABLES.md)
