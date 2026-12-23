# Retained request IDs

`chunkdb.requests` in the data directory root holds the results of commits with a [request ID](../protocol/request-ids.md). It exists from the first such commit.

## File

The header is 64 bytes: `CKRQ`, tag `u16` 1, zero `u16`, the nonzero data-directory identity (16 bytes), 36 zero bytes and a CRC32 of the first 60 bytes.
Records follow without padding. Each is a complete [CKGR decision](../design/COMMIT_GROUP_FORMAT.md#decision-payload) in synced mode with a request binding, a nonzero transaction ID, at least one table result, no members and no tag. The request binding holds the user name, empty without authentication, the ID bytes and the SHA-256 fingerprint of the request.
Transaction IDs strictly increase. A later record for the same user and ID replaces the earlier one.
Unexpired records are admitted in file order, and the oldest are dropped until the records, their keys and 256 bytes each fit the configured byte bound. The time of a record is its commit decision's creation time.

## Commit and recovery

A commit with an ID always uses the [directory transaction slot](transaction-intents.md#cross-table-decisions), also for one table, and its CKGR decision carries the request binding.
The replacement that commits the group therefore commits its data and its ID together. The writer then installs the member WALs, appends the result to this file and syncs it, and only afterwards replaces the decision with an idle slot.
The WAL frames of a decision over several tables also carry the [TXN TLV](wal-tlvs.md) with the same transaction ID. A one-table decision has none.
The idle slot names the transaction of the last record. Startup and `chunkdb_verify` refuse a file that is missing, damaged or ends at another record.
Only while the slot still holds a committed decision with an ID may the file lack that decision's record or end in part of it. The writer cuts that part or that record, appends the record again, syncs the file and then retires the decision.
An uncommitted decision leaves no record. Checkpoints, WAL retirement, COMPACT TOMBSTONES, DROP TABLE, RENAME, SWAP TABLES and RECOVER TABLE own no part of this file and cannot remove an ID.
When dropped records exceed the kept ones by more than 1 MiB, the next append writes the kept records and its own to a temporary file and replaces the inventory atomically. The kept records are the live ones. While WAL archiving is on, they are also all records that no published seal has.

## WAL archive

While WAL archiving is on, each pass copies the records after `request_txn` of the last published [seal](wal-archive.md) into an ID file `requests.<SHA-256>`. An ID file has the format of this file. Its records are complete, and the last one has the transaction `request_txn` of the seal that lists it.
A pass copies them after it has sealed the tables. A commit adds its record before its revision is complete, so a seal or an earlier one of its chain has the record of every commit that its tables hold.
While the archive cannot be reached, the records stay in `chunkdb.requests` and the file grows. SHOW STATUS counts them in `archive.staged_bytes`.
Two ID files, or an ID file and a backup, may hold the same record only with equal bytes.

## Backup

A backup includes `chunkdb.requests`, an idle `chunkdb.transactions` and its owner marker when any commit within its table cuts has a retained ID. A record is included when each table result found in the backup is at or below that table's cut. A record of dropped tables is included when it precedes the cut. Chunks left out by SKIP DAMAGED remove no record.
Full restore rewrites the three files with the new directory identity and the new epochs of the restored tables, and continues transaction IDs after the last one in the backup.
Restore from a WAL archive joins the records of the backup with those of the ID files from the seal that the backup names through the last seal it reads for a table. It keeps a record when every table revision in it is at or below the restored revision of that table. A table that was dropped before the restore point does not count. A record that names a table that the restore leaves out is dropped, and a restore of one table keeps only the records that name no other changed table.
It then applies the window and the byte bound that the seal at the restore point records, measured from that point. Transaction IDs continue after the last one in the backup and in the seals that it read. Without a kept record the restored directory has the transaction slot and its owner but no `chunkdb.requests`.
