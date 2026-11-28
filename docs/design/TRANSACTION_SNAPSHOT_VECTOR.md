# Transaction snapshot vectors

This contract specifies session ownership for [#136](https://github.com/chunkdb/chunkdb/issues/136).
A session can read from several entries and commit writes to one table using that table's synced transaction intent.
Multi-table writes require [commit groups](COMMIT_GROUPS.md). A write to a second table is refused with `INVALID_ARGUMENT`. Directory transaction IDs are pending.
Multi-table backups use a separate admission drain to take [one cut](BACKUP_DESIGN.md#cut-and-pin) for the currently supported write paths.

BEGIN creates a transaction without taking table snapshots.
Its first executable statement, including PING or DESCRIBE, captures the directory snapshot vector before execution.
COMMIT and ROLLBACK do not create a vector when no statement has run. SHOW CONNECTIONS, CANCEL and KILL CONNECTION run on the control path and can operate before capture.
A separate captured flag distinguishes a captured empty directory from a transaction that has not started a statement.
The first statement does not defer a table's cut until its first data access.
Cancellation and duration are checked before publishing the vector. An unavailable table contributes an error entry rather than a revision.

Each available vector entry owns its original table object, immutable table name and epoch, and registered snapshot.
It also owns that table's read set and private chunk copies. The first successfully staged write selects the single write table.
The session resolves names only in the original vector. Commit admission sorts the touched entries by epoch.
No mutable ambient current-table field determines the owner of a read set or private write.
An absent name or a replacement epoch produces a table-changed conflict rather than admitting a newly created table.
Only entries actually touched by a statement need to retain their table identity at commit.
Changing an untouched table does not invalidate an otherwise valid transaction.

Capture holds directory feature admission to stabilize the inventory. It takes only nonblocking table leases, keeps feed and ordinary request admission open, and registers each possible snapshot at its store's issued revision.
The first pass checks that producers have completed through each candidate revision. The second verifies that the table's monotonic clock still equals the registered value.
An accepted revision was complete before the start of the second pass and remained the last issued revision through that boundary. This certifies one instant for all accepted entries without draining leases or making ordinary writers take a directory lock.
Tables with unavailable owners, unfinished producers or changes during collection keep their captured error. Authorized use of a busy entry produces a `snapshot_busy` conflict, while a healthy table can still be used if an unrelated table could not join the cut.
Capture releases its short leases before returning. The vector retains snapshots and the original table objects without holding leases across statements.

Every transactional table statement resolves its original entry before obtaining its command lease.
The acquired store must own that exact snapshot, including after an ALTER that retains the table epoch but replaces the store.
Rights are checked for the statement and again for the written table at commit.
COMMIT takes exclusive feature metadata admission before checking identities and acquiring all touched table leases in epoch order.
Catalog DDL owns shared feature admission, so it completes before a competing COMMIT enters the gate, or begins admission after COMMIT acquired its last lease.
COMMIT releases feature admission before loading chunks, taking chunk locks or performing intent or WAL I/O.
Backup releases feature admission after sampling its cut and freezing the root manifest, before file linking and copying.
It never waits for table admission while holding the catalog operations mutex, because an already admitted exclusive table operation can need that mutex to finish.
The admission gate provides a condition-based deadline and cancellation wait, rather than polling a mutex or adding a sleep.
Plain statements use ordinary table leases. Transaction statements and COMMIT use deadline-aware table admission.
An empty cohort, missing original owner, duplicate epoch or expired admission is refused before returning any lease.
COMMIT retains the complete lease cohort until it returns. DROP, SWAP and RENAME drain leases while taking exclusive admission on their affected tables.
For a commit with writes, stores load and pin the target chunks before locking them in epoch and coordinate order. Read dependencies use shared locks and written chunks use exclusive locks.
The commit validates each participating history under these locks and holds them through publication of the written table. Chunk-lock and checkpoint ownership waits use the transaction deadline as well as statement cancellation.
READ ONLY COMMIT and ordinary COMMIT with no writes check the identity and registration of every touched snapshot. READ ONLY uses an empty chunk read set.

The configured read and written chunk bounds count distinct pairs of table epoch and coordinate across the whole transaction.
Equal coordinates in different tables count separately, and a lowered per-table counter cannot bypass the directory bound.
Private writes use the existing per-transaction and global byte reservations. A refused write to a second table leaves the first table's writes and byte charge intact.
Abort, rollback and connection close release the complete vector. Subsequent writes may retain history even on tables the session has yet to read.

Regression fixtures cover late reads after PING and DESCRIBE, table creation after an empty cut, DDL on touched and untouched tables, equal coordinates in different tables, and write skew across tables.
The catalog tests cover admission order, cancellation, failed final registration and DDL draining the leases of a COMMIT.
