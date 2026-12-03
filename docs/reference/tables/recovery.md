# RECOVER TABLE

A failure that leaves a table out of service fences it, while other tables keep serving.
Statements on that table return INTERNAL with the fenced message and its reason.
A store that is fail-closed after a durability failure or a failed snapshot generation fences its table too: it still serves reads, and changes return INTERNAL while the server log holds the reason.
A failed feed cleanup fences its table, whose statements return INTERNAL `feed cleanup failed`.
A column narrowing whose last manifest change fails before it is written fences its table; a refused narrowing still returns its refusal.
DESCRIBE of a fenced table shows the definition it served last; the change that fenced it may already be in its files.
RECOVER TABLE does for one fenced table what a server start does for every table.
It waits for the table's running statements and running backups, closes it, drops an interrupted narrowing, DROP NULL or ADD CHECK, and opens it from its files.
It removes interrupted creates, restores and drops for that name only with the exclusive catalog writer lock. A RESTORE TABLE still copying into the name keeps its copy.
A catalog opened with the multiple-process option can share the writer lock with other shared-mode catalogs. An exclusive catalog open is refused while any shared writer holds the lock, and shared-mode opens are refused while an exclusive writer holds it. This exclusion requires each shared writer to run a version that takes the shared lock.
Watches of a table that leaves service end with INTERNAL; watch it again after RECOVER TABLE to resume.
A table whose recovery fails stays fenced and out of service; a restart also recovers it.
A migration with an unknown outcome fences every table; RECOVER TABLE refuses it, and only a restart completes it.

This build creates INACTIVE commit-group owners. RECOVER TABLE and startup refuse unresolved GROUP WAL frames before attempting to repair the group. See [commit-group recovery discovery](../../durability/transaction-inputs.md#commit-group-recovery-discovery) and [joined recovery evidence](../../durability/transaction-inputs.md#joined-recovery-evidence).

[Table reference index](../TABLES.md)
