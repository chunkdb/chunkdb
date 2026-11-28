# Transaction snapshot vectors

This contract specifies session ownership for [#136](https://github.com/chunkdb/chunkdb/issues/136).
A session can read from several entries and commit writes to one table using that table's synced transaction intent.
Multi-table writes require [commit groups](COMMIT_GROUPS.md). A write to a second table is refused with `INVALID_ARGUMENT`. Directory transaction IDs and a shared backup cut are pending.

BEGIN creates a transaction without taking table snapshots.
Its first executable statement, including PING or DESCRIBE, captures the directory snapshot vector before execution.
COMMIT and ROLLBACK do not create a vector when no statement has run. SHOW CONNECTIONS, CANCEL and KILL CONNECTION run on the control path and can operate before capture.
A separate captured flag distinguishes a captured empty directory from a transaction that has not started a statement.
The first statement does not defer a table's cut until its first data access.
Capture failure publishes no partial vector, and cancellation and the transaction duration are checked after the final snapshot registration.

Each vector entry owns its original table object, immutable table name and epoch, and registered snapshot.
It also owns that table's read set and private chunk copies. The first successfully staged write selects the single write table.
The session resolves names only in the original vector. Commit admission sorts the touched entries by epoch.
No mutable ambient current-table field determines the owner of a read set or private write.
An absent name or a replacement epoch produces a table-changed conflict rather than admitting a newly created table.
Only entries actually touched by a statement need to retain their table identity at commit.
Changing an untouched table does not invalidate an otherwise valid transaction.

Snapshot capture owns no table lease on entry.
It excludes metadata and multi-table lease acquisition before pausing ordinary table admission in epoch order.
All existing mutations drain before snapshots are registered, and history registration completes before admission resumes.
The pause keeps each store, maintenance owner and attached feed alive.
The directory visibility gate is never held while waiting for table leases or chunk locks.
The vector owns snapshot history registrations rather than long-lived table leases, so an open idle transaction does not prevent DDL.

Every transactional table statement resolves its original entry before obtaining its command lease.
The acquired store must own that exact snapshot, including after an ALTER that retains the table epoch but replaces the store.
Rights are checked for the statement and again for the written table at commit.
COMMIT takes exclusive feature metadata admission before checking identities and acquiring all touched table leases in epoch order.
Catalog DDL owns shared feature admission, so it completes before a competing COMMIT enters the gate, or begins admission after COMMIT acquired its last lease.
COMMIT releases feature admission before loading chunks, taking chunk locks or performing intent or WAL I/O.
It never waits for table admission while holding the catalog operations mutex, because an already admitted exclusive table operation can need that mutex to finish.
The admission gate provides a condition-based deadline and cancellation wait, rather than polling a mutex or adding a sleep.
Plain statements use ordinary table leases. Transaction statements and COMMIT use deadline-aware table admission.
An empty cohort, missing original owner, duplicate epoch or expired admission is refused before returning any lease.
COMMIT retains the complete lease cohort until it returns. DROP, SWAP and RENAME drain leases while taking exclusive admission on their affected tables.
For a commit with writes, stores load and pin the target chunks before locking them in epoch and coordinate order. Read dependencies use shared locks and written chunks use exclusive locks.
The commit validates each participating history under these locks and holds them through publication of the written table. Every conflict occurs before the writer creates its intent.
READ ONLY COMMIT checks table identity without building or validating a chunk read set. Ordinary COMMIT with no writes checks the touched snapshots are still registered.

The configured read and written chunk bounds count distinct pairs of table epoch and coordinate across the whole transaction.
Equal coordinates in different tables count separately, and a lowered per-table counter cannot bypass the directory bound.
Private writes use the existing per-transaction and global byte reservations. A refused write to a second table leaves the first table's writes and byte charge intact.
Abort, rollback and connection close release the complete vector. The first executable statement pauses catalog table admission and registers one snapshot per serving table. Subsequent writes may retain history for these snapshots even on tables the session has yet to read.

Regression fixtures cover late reads after PING and DESCRIBE, table creation after an empty cut, DDL on touched and untouched tables, equal coordinates in different tables, and write skew across tables.
The catalog tests cover admission order, cancellation, failed final registration and DDL draining the leases of a COMMIT.
