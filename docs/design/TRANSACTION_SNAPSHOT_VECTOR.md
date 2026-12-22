# Transaction snapshot vectors

This contract specifies session ownership for [#136](https://github.com/chunkdb/chunkdb/issues/136).
One write table uses its synced transaction intent. Multi-table writes share a [synced directory decision](../storage-format/transaction-intents.md#cross-table-decisions) with one transaction ID.
Multi-table backups use a separate admission drain to take [one cut](BACKUP_DESIGN.md#cut-and-pin) for the currently supported write paths.

BEGIN creates a transaction without taking table snapshots.
Its first executable statement, including PING or DESCRIBE, captures the directory snapshot vector before execution.
COMMIT and ROLLBACK do not create a vector when no statement has run. SHOW CONNECTIONS, CANCEL and KILL CONNECTION run on the control path and can operate before capture.
A separate captured flag distinguishes a captured empty directory from a transaction that has not started a statement.
The first statement does not defer a table's cut until its first data access.
Cancellation and duration are checked before publishing the vector. An unavailable table contributes an error entry rather than a revision.

Each available vector entry owns its original table object, immutable table name and epoch, and registered snapshot.
It also owns that table's whole-chunk read set, private chunk copies and sparse block journal. Staged writes hold nothing against DDL. A change that wins admission first makes COMMIT report `table_changed`, and admission for COMMIT holds DDL back with the complete lease cohort.
The session resolves names only in the original vector. Commit admission sorts the touched entries by epoch.
No mutable ambient current-table field determines the owner of a read set or private write.
An absent name or a replacement epoch produces a table-changed conflict rather than admitting a newly created table.
Only entries actually touched by a statement need to retain their table identity at commit.
Changing an untouched table does not invalidate an otherwise valid transaction.

Capture holds the shared table directory mutex to stabilize membership. It filters entries by the session's READ rights and reserves bookkeeping against both transaction byte limits before registering any snapshot. It takes nonblocking table leases, keeps feed and ordinary request admission open, and registers each admitted snapshot at its store's issued revision.
The first pass checks that producers have completed through each candidate revision. The second verifies that the table's monotonic clock still equals the registered value.
An accepted revision was complete before the start of the second pass and remained the last issued revision through that boundary. This certifies one instant for all accepted entries without draining leases or making ordinary writers take a directory lock.
Tables with unavailable owners, unfinished producers or changes during collection keep their captured error. Authorized use of a busy entry produces a `snapshot_busy` conflict, while a healthy table can still be used if an unrelated table could not join the cut.
Capture releases its short leases before returning. The vector retains snapshots and the original table objects without holding leases across statements.

Every transactional table statement resolves its original entry before obtaining its command lease.
The acquired store must own that exact snapshot, including after an ALTER that retains the table epoch but replaces the store.
Rights are checked for the statement and again for every written table at commit.
COMMIT checks directory identities and tries to lease all touched tables in epoch order. If a participant is busy, it releases the partial cohort and the directory mutex before waiting on that table, then rechecks the complete cohort.
Capture and COMMIT proceed independently of feature admission, including when unrelated DDL is queued on backup metadata or a backup pin.
Backup releases feature admission after sampling its cut and freezing the root manifest, before file linking and copying.
It never waits for table admission while holding the catalog operations mutex, because an already admitted exclusive table operation can need that mutex to finish.
The admission gate provides a condition-based deadline and cancellation wait, rather than polling a mutex or adding a sleep.
Plain statements use ordinary table leases. Transaction statements and COMMIT use deadline-aware table admission.
An empty cohort, missing original owner, duplicate epoch or expired admission is refused before returning any lease.
COMMIT retains the complete lease cohort until it returns. DROP, SWAP and RENAME drain leases while taking exclusive admission on their affected tables.
For a commit with writes, stores load and pin the target chunks before locking them in epoch and coordinate order. Read dependencies use shared locks and written chunks use exclusive locks.
The commit validates each participating history under these locks and holds them through publication of all written tables. Cache admission, chunk-lock and checkpoint ownership waits use the transaction deadline as well as statement cancellation.
Whole-chunk dependencies validate the producing revision. Block dependencies validate the captured row's presence and exact stored values, including on tables the transaction only read.
Cache admission keeps the native mutex fast path and adds a waiter-count read on unlock. Timed waiters use a shared wake-up channel per store. File I/O already issued by the committing thread remains synchronous.
READ ONLY COMMIT and ordinary COMMIT with no writes check the identity and registration of every touched snapshot. READ ONLY uses an empty chunk read set.
DESCRIBE observes identity and registration only. Its informational revision adds no chunk dependency.

The configured read and written chunk bounds count distinct pairs of table epoch and coordinate across the whole transaction.
Equal coordinates in different tables count separately, and a lowered per-table counter cannot bypass the directory bound.
Snapshot entries, private chunk copies and sparse journals share the per-transaction and global byte reservations. A refused statement leaves the earlier writes and their byte charge intact.
Abort, rollback and connection close release the complete vector. Subsequent writes may retain history even on tables the session has yet to read.

Regression fixtures cover late reads after PING and DESCRIBE, table creation after an empty cut, DDL on touched and untouched tables, equal coordinates in different tables, and write skew across tables.
The catalog tests cover admission order, cancellation, failed final registration and DDL draining the leases of a COMMIT.
