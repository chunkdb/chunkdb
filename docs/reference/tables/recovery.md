# RECOVER TABLE

A failure that leaves a table out of service fences it, while other tables keep serving.

Use SHOW STATUS to find the fence reason. DESCRIBE returns `fenced` and a null `revision` when the definition is available. Otherwise it returns INTERNAL. An interrupted change may already be in the files.

A durability or snapshot publication failure can leave reads available while writes fail with INTERNAL. Failed feed cleanup takes the table out of service. An index failure can require [index recovery](secondary-indexes.md).

RECOVER TABLE does for one fenced table what a server start does for every table.
It waits for the table's running statements and running backups, closes it, drops an interrupted narrowing, DROP NULL or ADD CHECK, and opens it from its files.
It removes interrupted creates, restores and drops for that name only with the exclusive catalog writer lock. A RESTORE TABLE still copying into the name keeps its copy.
Watches of a table that leaves service end with INTERNAL; watch it again after RECOVER TABLE to resume.

If recovery fails, the table stays fenced. A writer restart retries recovery.

A migration with an unknown outcome fences every table; RECOVER TABLE refuses it, and only a restart completes it.

An exclusive writer restart resolves an interrupted [cross-table transaction](../../durability/transaction-inputs.md) before opening any table. RECOVER TABLE cannot resolve a directory decision. Unowned GROUP frames stop recovery.

[Table reference index](../TABLES.md)
