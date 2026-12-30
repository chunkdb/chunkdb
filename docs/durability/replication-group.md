# Replication group durability

The creation of a group holds the exclusive writer lock and the serving lease of the directory. A read-only server holds a shared serving lease as long as it has the live directory open. An active one prevents the creation, and a member excludes new ones. This lease lives under `.chunkdb.lock` and is independent of the writer lock. Reading a complete backup requires no serving lease.

`--replication-create` first opens the directory as a standalone one, which finishes any recovery, and closes it. It then checks the names and the access of every file that the genesis will have, and reads every table as `chunkdb_verify` does. Only then it writes the first administrator if there are no users, enables the missing features and activates `quorum_failover`. So a directory that cannot be sealed is refused as a standalone one.

After the activation the server syncs the directory cut and publishes a checked decision with the group ID, the cut and the member. The group ID and the identity are random and become durable with the decision. The server syncs the genesis inventory and its parent before it publishes the empty directory log. It syncs the log and its parent before it publishes the membership in the manifest. It syncs the manifest and its parent, then removes the decision and syncs the parent again. A start that finds a decision verifies the full cut again and completes the membership.

| The start ends | The next start |
|---|---|
| before the activation of `quorum_failover` | The directory is a standalone one. The same command starts again. |
| after it and before the decision | No standalone server serves the directory. The same command goes on, and looks for a group first if it has a peer list. |
| after the decision | The server finishes the group with the stored ID and identity. It needs only the peer secret and its TLS files. |

A server that joins a group checks its directory before it writes anything. It then makes its identity durable, and only then asks the group. The admission is an entry in the log of the group, so it is on a majority before the server hears of it. What the server needs from there on is in one file, which it replaces as a whole.

| The start of a joining server ends | The next start |
|---|---|
| before its request is durable | The directory is empty. The server makes a new identity. |
| after it, before or after the leader commits the entry | The server asks again with the same identity. The leader answers from its log and adds no second entry. |
| after the admission is durable | The server finishes the directory without another member. It needs only the peer secret and its TLS files. |
| as a member without its first copy | The server refuses reads and copies the directory when a leader connects to it. While nobody does, it asks the listed servers and the member that admitted it. If another server has taken its place meanwhile, it shows the role `removed`. Stop it then, and start on an empty directory. |
| during the first installation | The guard decides: still no copy, or the complete one. |

A server whose disk is lost after its request has a new identity. The old one stays in the list as a learner without a vote until the new one takes its place. If it was admitted to replace a voter, the new one waits for another `REPLACE MEMBER`.

A member keeps its identity for good. Startup checks that the inventory and the log belong to this directory and this member. A replication log, inventory, change marker or applied position without a membership fences both the server and the offline tools. [Replication membership storage format](../storage-format/replication-membership.md)

The backup of a member has no membership, log, term or vote, and a restore gives the directory a new ID and every table a new epoch. The genesis digest covers both, and the group ID of `--replication-create` is random. So a group from a backup shares nothing with the old one, and the peer greeting between members of the two is refused on both sides, also with the same peer secret. An interrupted restore leaves its destination absent or guarded, as for a standalone backup. [Back up and restore a replication group](../backup/replication-group.md)

## Directory log

The log is a small header and a chain of [append-only segments](../storage-format/replication-log.md). A member syncs an append before it confirms it. A leader writes its own entries in batches and counts itself only after the sync. A successful append reports the last position it matched, and the committed index advances at most through that position. An empty or partial append keeps an uncommitted suffix. A conflicting one replaces it, but never a committed entry. After a failed write or sync the member uses the log no more until a restart.

The applied position is a small record of its own. The member replaces and syncs it after the tables are durable through that entry. Once the log holds more than [`--replication-log-retain-bytes`](../SERVER_FLAGS.md#replication-group), the member moves the base in the header to a position at or below the applied one and removes the segments before it. The header is written to a temporary file, synced, renamed over the previous one and confirmed by a sync of the parent, so a crash leaves the old base or the new one.

Startup syncs the surviving header, manifest and their directory before it serves. It removes an append that a crash interrupted, because nobody confirmed it. Any other damage prevents the start.

## Directory recovery and transfer

Startup holds the exclusive writer lock and the serving lease. It finishes a guarded installation and applies committed entries before it opens the tables to reads. That needs no other member.

A member that the leader's log can no longer serve takes the leader's directory. The leader serves a private copy of it. The receiver verifies the checksums, table names and epochs, catalog and applied position. A table that keeps its epoch cannot lose revisions or change its lineage. Created, dropped, renamed and replaced tables take effect in the same switch. The receiver constructs the new log, inventory and applied proof with its own directory and membership. The new log starts at the copy and has no entry. A copy at or below the committed position of the receiver is refused.

Tables arrive in checked pieces of at most 1 MiB. Each complete file is synced, and the complete tree is synced before it gets its final private name. A lost connection or a restart keeps the staged pieces. The next attempt hashes them again and fetches only what is missing. Files of a local table with the same epoch are copied when their bytes match. The receiver needs memory for one piece, plus the list of file names while it checks a tree.

The installation publishes a [checked install guard](../storage-format/replication-membership.md#guarded-directory-installation) once the private copy is synced. Before that it checks that the member still follows the same leader in the same term and that its committed position has not reached the copy. An interrupted transfer without a guard leaves the prior cut intact. After a durable guard, recovery finishes the switch. It parks the old tables, renames the new tree into place and replaces the metadata, inventory, log and applied proof. No reader sees the state between the two table moves, including when one name gets a new epoch. It syncs both parents after each move and verifies the installed cut before removing the guard and syncing its parent. Missing or inconsistent evidence prevents service.

A running member receives and stages the directory outside the statement gate. A failure up to that point leaves the current cut in service. Publication waits for running statements while holding back new ones, then updates the directory and reloads changed stores and user rights before admitting another command. A failure during publication fences commands until recovery. The connection and the snapshot have a time limit of 30 seconds together, and every table piece gets the same time anew.

`chunkdb_verify` reports an unfinished creation, unapplied entries, an unfinished change of a table or a pending installation as recovery required when the evidence validates. Invalid evidence or a missing required record is damage.

## Local term and vote durability

The member records its term and its vote in the data-directory manifest, under the exclusive writer lock and the serving lease. A replacement reads the live manifest and checks the directory identity, the membership and the previous term and vote. It preserves the other fields. The update syncs the temporary manifest, atomically replaces the live manifest and syncs its parent directory before the member answers.

The record always has the same size, and the creation of a group leaves room for it in the 64 KiB of the manifest. A failed publication or sync fences the member until a restart.

The local term can only increase. In a positive term, the first vote fixes the chosen member for that term. Repeating the same vote is idempotent. A different choice or clearing the choice in that term is refused. Advancing to a higher term can record an empty vote or a voter. A successful replacement is durable across restart.

A failure after replacement can leave the new bytes visible while the caller still holds its prior state. Further publication with that stale state is refused. Startup validates the surviving manifest and confirms it with file and directory sync before serving. A process crash before replacement leaves the prior record. A storage crash before directory sync can preserve either complete record. [Term and vote storage format](../storage-format/replication-membership.md#local-term-and-vote)

## Elections and membership

A restart grants no leadership. Voters draw a fresh monotonic timeout of 1 to 2 seconds. A voter that scans a table for an [index from the log](../design/INDEXES.md#replication-groups) waits 6 seconds longer, so that a voter which can take writes at once wins. A valid leader contact or a granted vote resets the timeout. On expiry a voter persists its next term and self-vote before campaigning. Voters compare last durable term first, then index, and check the prefix for equal positions. A voter also accepts a candidate or leader that its own log does not list as a voter, because the entry admitting it can be the one still missing. If the log does not name that member at all, its member record tells who it is, and the voter keeps the record only in memory. Each candidate counts votes and receipts by its own latest configuration. A higher term from a peer whose removal has not committed revokes leadership before the member persists it and replies. A failed publication fences participation until recovery.

The leader sends appends or heartbeats at 200 ms intervals. It needs a majority of distinct voters to elect it, and another majority to store its current-term start before it admits membership writes. A leader without quorum contact for an election timeout steps down. Timing controls progress. A membership entry requires its own matching durable receipts in that term, even before the leader detects a partition.

Adding or replacing a voter with a caught-up learner, by a statement or by itself, or removing a voter first commits a joint configuration with separate majorities of the old and new sets. The leader then commits the final configuration with a new-set majority. Each member calculates quorums from its latest durable configuration, including a pending change. A new leader can finish an inherited joint change after committing its term start. A removed voter keeps its part in elections until the final entry commits, since it can hold the only surviving copy. If elected then, it commits that entry and steps down. After the commit nobody contacts it, and every member that it contacts answers that it was removed. It then starts no election any more. Replacing a conflicting private suffix restores the configuration at the matching prefix. The admission and the removal of a learner are one entry each and need a majority of the voters.

Success of a membership statement requires the serving term to match the session again and a quorum to confirm the committed final cut. A minority cannot acknowledge the change. A lost term, interrupted response or expired wait after staging leaves an unknown outcome. Check the committed members on the next leader.

## Synchronous writes

A member puts the complete effect of a write in the directory log before any table changes. The leader acknowledges a write after a majority of the latest voter configuration has synced its log entry and the leader has applied it. A table's own durability mode does not weaken this. An acknowledged write survives the loss of any minority of members, and every later leader has it. [Operate a group](../reference/server/replication-group.md#take-writes-with-a-quorum)

An entry without a majority stays invisible to reads and feeds on every member. A later leader commits it or replaces it, and a replaced entry leaves nothing to undo. The client learns `OUTCOME_UNKNOWN stage=replication_quorum` when the wait limit passes or the leadership changes first.

Members apply committed entries in log order and write their native WALs without a sync. The log keeps each entry until every table has it durably, so a crash can lose no applied change. Startup drops an interrupted log append, cuts unsynced WAL tails of the chunks that later entries name, and applies the committed entries that the tables miss before it serves reads. A transaction that was applied in part is always completed. A chunk at or above an entry's revision proves that the entry was committed.

A failed log write or an entry that cannot be applied fences the member and stops the server. The next start reads the log again. A chunk that differs from the revision an entry follows is divergence. Replace such a member with a fresh copy.

A member that lacks entries which the leader's log no longer has replaces its directory with a copy of the leader's. Tables, users, catalog revision, retained request results, the log base and the applied position switch under one guard, and startup finishes a switch that was interrupted. The copy holds exactly the entries through its index. Nothing that the group acknowledged is lost by it: the member never confirmed the entries it lacked, and everything after the copy arrives through the log.

Tombstones of deleted chunks and their compaction are log entries too, and so are changes of tables, names, indexes, slots, users, grants and features, and migrations. A success of one of these statements has the same guarantee as an acknowledged write. A member makes the earlier writes of a table durable before it publishes the table's new definition. Before the first step of such a statement or of a compaction, each member durably names its log entry in `chunkdb.replication.apply`. A restart finishes exactly that change. See [The change marker](../design/SYNCHRONOUS_WRITES.md#the-change-marker).

FLUSH WAL makes the applied entries of the member it runs on durable in its tables. It says nothing about other members. `chunkdb_verify` checks every batch of the log and reports entries that the next start applies.
