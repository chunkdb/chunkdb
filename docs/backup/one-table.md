# Restore one table

## Into a running server

```text
RESTORE TABLE world FROM 'snapshot' AS world_restored
SWAP TABLES world, world_restored
DROP TABLE world_restored
```

RESTORE TABLE copies one table of a completed backup under `--backup-dir` into a new table while the server keeps serving. It needs MANAGES USERS, ADMIN on `*`, or BACKUP together with ADMIN on the new name, a matching prefix or `*`. The restored table falls under the grants that match its new name.

The new table gets a new epoch with the backed-up epoch and cut as its lineage, and it appears when publication succeeds. An interruption before publication leaves the table name unused, and a writer restart removes abandoned staging data. Server shutdown, CANCEL, KILL CONNECTION or a statement timeout can stop the restore before its publication decision. A client disconnect alone leaves it running. SHOW CONNECTIONS shows the copy's progress.

The backed-up table must have `table_lineage`, options that the server's option flags allow, and the same table features as this directory, with these exceptions:

- `commit_groups` follows the destination directory.
- A backup taken before `write_tags` was enabled can be restored into a directory that enables it. The reverse is refused.
- An indexed table needs `secondary_indexes` enabled at the destination. The writer rebuilds the index files.
- A table with `shared_durability_log` keeps that feature and needs WAL archiving off.

SWAP TABLES then exchanges the names as one durable operation, and DROP TABLE removes the replaced data now under the other name. A consumer of `world` sees the restored epoch and resumes by its [lineage](../CHANGE_FEED.md) or receives resync.

After the swap, `world` reports each unchanged chunk at a version above every version it gave before, so an IF VERSION write with an earlier version is refused. SWAP TABLES, ALTER TABLE ... RENAME TO or RESTORE TABLE can invalidate earlier versions even if the statement fails. Read the chunk again before a conditional write. See [Table names](../reference/tables/table-names.md).

## Offline

With the server stopped, `chunkdb_restore --table` adds one table from a directory backup to a data directory as a new table:

```sh
chunkdb_restore --table world --as world_restored /backups/snapshot /var/lib/chunkdb
```

The destination may be an existing data directory, or an absent or empty directory that will hold only this table and no users. The epoch, lineage and feature rules are those of RESTORE TABLE. Users, grants and migration records of the backup are not restored. The table falls under the grants that match its name.

The tool opens each table of the data directory, so a table that does not open, such as one with a damaged chunk, stops the restore. [Quarantine that chunk](damaged-chunks.md) first.

If the restore stops before publication in an existing data directory, the next writer start removes the staged table. For an absent or empty destination, the tool prepares the directory in a private sibling and publishes it only when complete. After a crash before publication, remove the unused `.chunkdb.restore-table.*` sibling once the restore has stopped. After a crash during or after publication, the destination may contain the complete restored table.

### Restore an area

`--area cx0 cy0 TO cx1 cy1` restores only the chunks in that range, with a third coordinate on each side for a three-dimensional table. The restored table has no data, tombstones or other chunk identities outside the area.

If the area leaves out any chunk of the table, a watch started with AFTER from the parent epoch receives `resync`, even at the exact backup cut. Rebuild consumer state from the restored table and remove chunks missing from the new baseline.

A transaction, an area write or a multi-chunk follower APPLY commits all its chunks at one revision. An area that holds only some of them splits that commit, and restore refuses it and names the revisions. `--allow-split` restores such an area anyway and prints them. Restore finds them in the revisions the backed-up images, tombstones and WAL frames still hold, so a commit an image has since absorbed is not found.

## Split transactions

A backup holds every cross-table transaction whole or not at all, so restoring the whole backup never splits one. Restoring one table leaves out the other tables' parts. Restore refuses it and names the transaction IDs when the table's backed-up WAL still names a transaction that also changed another table of the backup.

`--allow-split`, or `ALLOW SPLIT` in the statement, restores the table anyway and prints or returns those IDs. A transaction that a checkpoint has absorbed into chunk images is no longer named and is not found. A table that was dropped before the backup does not count. Archive restore of one table has the same rule, see [Transactions over several tables](point-in-time.md#transactions-over-several-tables).

[Back up and restore data](../BACKUP.md)
