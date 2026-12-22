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
An uncommitted decision leaves no record. Checkpoints, WAL retirement and archives, COMPACT TOMBSTONES, DROP TABLE, RENAME, SWAP TABLES and RECOVER TABLE own no part of this file and cannot remove an ID.
When dropped records exceed the live ones by more than 1 MiB, the next append writes the live records and its own to a temporary file and replaces the inventory atomically.

## Backup

A backup includes `chunkdb.requests`, an idle `chunkdb.transactions` and its owner marker when any commit within its table cuts has a retained ID. A record is included when each table result found in the backup is at or below that table's cut. A record of dropped tables is included when it precedes the cut. Chunks left out by SKIP DAMAGED remove no record.
Full restore rewrites the three files with the new directory identity and continues transaction IDs after the last one in the backup.
