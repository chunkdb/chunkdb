# Online table restore: design

`RESTORE TABLE t FROM 'snapshot' [AS t_restored] [ALLOW SPLIT]` copies one table of a completed backup into a running writer as a new table (#158).
`SWAP TABLES t, t_restored` then exchanges the two names atomically; the restore itself never replaces a live table.
`ALTER TABLE t RENAME TO u` moves one table to a free name with the same machinery.
The [backup design](BACKUP_DESIGN.md) defines backups, cuts and lineage; the [table catalog](TABLES_DESIGN.md) defines table publication.

## Statement and rights

The backup path is resolved like `BACKUP TO`: relative to `--backup-dir`, with no `..`, rooted path, backslash or link below the resolved directory.
`t` names a table cut in the backup; without `AS` the restored table keeps that name.
The new name must not exist, be fenced, or be published by another statement before the restore publishes.
RESTORE TABLE needs MANAGES USERS, ADMIN on `*`, or BACKUP together with ADMIN on the new name, the right CREATE TABLE needs; the backup may hold any table, and the restored table falls under the grants that match its new name.
SWAP TABLES needs ADMIN on both names; grants stay with names, so each grant applies to the table now under its name.
Both statements are refused inside a transaction and on a `--read-only` server.

## Identity

The restored table gets a new epoch; its lineage records the backed-up epoch and the backup cut as parent epoch and fork revision.
Its clock restarts at the cut's successor, the data directory's version floor or one above the copy's name floor, whichever is highest.
Under catalog admission just before publication, the copy raises its name floor to the directory floor as needed and refuses publication if a reservation above the resulting floor would exhaust the clock.
Each chunk keeps its committed revision, commit time and deletion floor and reports the higher of its revision and the name floor to clients with a versioned read.
Retained slots get the new epoch at the cut, with no archived history, exactly as the offline restore does.
The table must have `table_lineage` and match the directory's table-owned feature bits apart from `commit_groups`, which follows the destination owner.
SWAP keeps each table's epoch: identity travels with the data, and only the name that reaches it changes.
The 2.0 plan asked for new epochs on both tables; that would rewrite every file of both, and would end the exact-fork resume of a restored table, while a name reaching another epoch already makes its consumers resume by lineage or resync.

## Building and publication

The restore copies only the table's inventory files into a private directory under `.chunkdb.staging`, the place CREATE TABLE builds tables.
Before copying, it checks the source directory manifest and any claimed INACTIVE owner root against the backup inventory.
Each copied file's length and CRC must match the backup inventory, and the table directory in the backup must hold exactly those files, all regular.
The copy is then checked against its cut like a backup inventory check, rebound to the new identity with the offline restore's code, verified like `chunkdb_verify`, and synced.
Online rebind adds the destination's `write_tags` bit to a legacy table only when it writes the staged manifest. All copied data are checked under the source feature masks first.
Rebinding drops a column narrowing, DROP NULL check or ADD CHECK that the backup caught running: it belonged to the backed-up table, and the restored schema is the one before it.
Until publication the table is in no catalog listing and no statement can name it.
Publication takes the catalog's table operations, checks the name again and renames the directory into `tables/` without replacing anything, then syncs both parents.
The rename is the commit point; the store is opened and served afterwards, as CREATE TABLE does.
A failure before the rename removes the private directory; a crash before it leaves the directory for the next writer start to remove.
The catalog records the private directory while the restore runs, so RECOVER TABLE of the same name, which removes the interrupted operations of that name, leaves it alone.
A failure after the rename that leaves the table unopened moves it out again, or fences its name until RECOVER TABLE.
The backup is only read; a backup that changes while it is copied fails the checksum check.
After copying, the restore takes the feature metadata gate shared and checks the destination features and scope before rewriting the staged table.
It holds that gate through verification, sync, publication and serving admission so feature activation cannot change the chosen owner.
The copy itself holds no catalog gate, so other DDL, backups and feature activation proceed while it runs.

## Cancellation and progress

Server shutdown, CANCEL, KILL CONNECTION or a statement timeout cancels a running restore at the next block, file or step boundary before the rename; nothing is published.
After the rename the statement reports its real outcome.
A client disconnect does not cancel it, as for BACKUP.
The server logs the start, each tenth of the copied bytes, and the end, with the table, files and bytes.
The statement also reports its files and bytes copied of the totals before the first file and after each one; SHOW CONNECTIONS lists them as `progress` until the statement completes.
The report is kept on the statement's control under its own mutex, which only the report and a listing take, so no hot path takes a new lock.
The reply names the table, epoch, parent epoch, fork revision, files and bytes.

## Swap

SWAP takes the feature and backup metadata gates shared, as RECOVER TABLE does, so no backup pins a table while a swap waits for it.
It then takes the tables' DDL locks and exclusive access in name order, so two swaps of overlapping tables cannot deadlock, then the catalog's table operations.
It waits for running statements on both tables, makes their acknowledged writes durable with a WAL barrier and closes both stores; files a closing store leaves unsynced are carried to the reopened store under the new path.
CANCEL, KILL CONNECTION or a statement timeout can stop the swap before it closes the stores and records name floors for ordinary tables, leaving both tables serving under their names.
On Linux and macOS an atomic directory exchange swaps `tables/t` and `tables/t_restored` (`renameat2(RENAME_EXCHANGE)` or `renamex_np(RENAME_SWAP)`).
On Linux and macOS, a file system without an atomic exchange refuses the swap and both tables reopen under their original names with their recorded name floors.
Windows uses three renames under one [swap guard](SWAP_GUARD.md).
After the exchange the parent directory is synced and each store is reopened under its new name as a new table object.
After writer recovery, both directories are under their old names or both are exchanged. Each directory is a complete table.
A name-floor replacement with an unconfirmed directory sync and a failure after the exchange that leaves a name unserved both fence the affected name until RECOVER TABLE or a restart.
Open transactions on either table end with CONFLICT at their next statement, because their snapshot belongs to the closed store.

## Rename

`ALTER TABLE t RENAME TO u` admits like SWAP: the feature and backup metadata gates shared, then the table's DDL lock, exclusive access and the catalog's table operations.
It needs ADMIN on both names, because the grants move with the table: each user's grant on `t` goes to `u`, the higher right kept where a user has both, and `t` keeps none.
The name `u` must be free: no table, no fence, and no directory under `tables/`.
It makes acknowledged writes durable with a WAL barrier and raises the directory version floor before entering the statement decision.
CANCEL, KILL CONNECTION or a statement timeout can stop the rename before that decision.
When the users file holds grants that change, the server syncs a version-2 journal before closing the store.
The server records the name floor for an ordinary table, moves `tables/t` to `tables/u` without replacing an entry, and syncs the parent directory.
The server then publishes the grants to any live users registry, writes the users file and removes the journal.
GRANT and REVOKE take the catalog's table operations too, as DROP TABLE and MIGRATE change grants under them, so each runs before or after the whole rename.
At startup the writer uses the journal's table identity to determine which directory contains the table.
If it is still at `tables/t`, the writer discards the journal and leaves the grants as they were.
If it is at `tables/u`, the writer syncs the parent directory and completes the grant change.
DROP TABLE journals the removal of its grants the same way, with its move to `.chunkdb.dropped/` as the commit point.
A refused directory move discards the journal and reopens the table under `t` with its grants and any recorded name floor.
A name-floor write failure leaves the table and grants under `t` and discards the journal.
A name-floor replacement with an unconfirmed sync fences `t` until RECOVER TABLE or a restart.
A failure to sync the rename fences both names, as a failed swap does, because a crash could still undo it; with a journal the catalog refuses statements until the restart that decides it.
A failure to write the grants after a durable rename fences the new name and the catalog refuses statements until restart.
When a live users registry is present, its grants already follow the rename at this point.
A failure to open the renamed table fences `u`; the rename is durable, and the grants moved with it.
An unresolved grant journal requires a writer restart.
With no unresolved grant journal, a table fence can be cleared by RECOVER TABLE of that name or a restart.
If `tables/t` is gone, RECOVER TABLE t frees that name.
The epoch, lineage, slots and their positions stay: a consumer resumes by the new name with its saved position, without resync, and the old name reaches nothing.
Watches of the table end with INTERNAL `watched table was renamed; watch it again`, and open transactions end with CONFLICT.
MIGRATE does not take RENAME TO: its redo journal has no directory rename.

## Feed consumers

Watches of either table end with INTERNAL `watched table was swapped; watch it again`.
A consumer resumes by name with its saved epoch and revision; the name now reaches another epoch, so the feed answers by lineage.
A position in the parent epoch exactly at the fork revision continues on the restored table while the change feed rules prove no change is missing; any other position receives resync.
A durable slot belongs to its table's data, so it moves with the data; a restored table's slots start at the cut.
A slot's saved position then no longer matches its consumer, so the restore marks each slot to resync, and the swap marks both tables' slots durably before the exchange.
A watch without AFTER on a marked slot starts with resync; one with AFTER follows the epoch and lineage rules; an acknowledgement past the position clears the mark.
A crash before the exchange leaves the marks, costing one extra resync; a refused exchange puts the slot records back.

## Checks

Parser tests cover both statements and their errors; engine tests cover rights, read-only refusal, transactions and replies.
A protocol test holds a restore after each progress report and checks SHOW CONNECTIONS against it, and that the table is not visible until the reply.
Catalog tests restore into a new name, compare chunks, versions, tombstones and slots with the backup cut, and check the new epoch and lineage.
Failure tests inject copy, verification and publication failures and show that no table or staging directory remains.
Subprocess crash tests stop at every restore step and every swap step; the restarted catalog has the table completely or not at all, and both names or neither exchanged.
Rename tests check epoch, data, tombstones and slots under the new name, the ended watch, the refusals and each injected failure, the grants after a failed journal, name floor, users write or open, and a REVOKE that waits for the rename.
Crash tests stop before the rename, after it and after its sync, and with grants after the journal, after the name floor, after the move and around the users write.
Feed tests watch a swapped name from the old epoch and receive resync, or continue from the exact fork revision.
Slot tests watch restored and swapped slots without AFTER and receive resync until an acknowledgement, and check the marks after each swap crash point and a refused swap.
`chunkdb_verify` reports pending Windows swaps and checks their guards and table identities.
