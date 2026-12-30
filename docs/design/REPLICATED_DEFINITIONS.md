# Definitions in the replication log

In a [replication group](../reference/server/replication-group.md) every change of a definition is one entry of the log with its complete decided effect. This note has what the entries hold, how the election records follow the users file, and how definitions and writes are ordered. [Synchronous writes](SYNCHRONOUS_WRITES.md) has the way of each statement from the leader to the members, and [the storage format](../storage-format/replication-log.md#definition-entries) the bytes.

## What an entry holds

| Statement | Entry |
|---|---|
| `CREATE TABLE`, `ALTER TABLE` | Epoch, name, the resulting table manifest, and for an ALTER its revision |
| `DROP TABLE` | Epoch, name, a version floor for the name, and the records of the users that lose a grant on exactly this name |
| `ALTER TABLE ... RENAME TO` | Epoch, old and new name, a version floor, and the records of the users whose grants move |
| `SWAP TABLES` | Epoch, old and new name of both tables, and a version floor |
| `CREATE INDEX`, `DROP INDEX` | The resulting table manifest, of which only the indexes count |
| `CREATE SLOT`, `DROP SLOT`, the first owner of a slot | Epoch, slot name, the record of the slot, and for a new slot the revision at which it starts |
| `CREATE USER`, `ALTER USER`, `DROP USER`, `GRANT`, `REVOKE` | The complete record of each changed user, or its removal, and the digests of `chunkdb.users` before and after |
| `ENABLE FEATURE` | The feature bits |
| `MIGRATE` | All of the above that its steps change, with the record for the ledger and the number of records before it |
| `COMPACT TOMBSTONES` | Epoch, bound and revision |

The entry has the result and not the statement, because a member could compute another one: epochs, times, positions and salted verifiers differ, and a later version can have other rules. One statement is one entry, also with several parts. Two entries would leave half of it when the leader fails between them. A member stores only an entry that it can apply, so an old program refuses the append instead of failing later.

A statement that finds nothing to do makes no entry. It [asks a quorum](SYNCHRONOUS_WRITES.md#statements-and-replies) before it answers.

## The election record repeats the digest of the users

A leader begins its term with an election record. The record names the members and has the SHA-256 digests of the users file and of the catalog record. The digest of the users means the file after every entry before the record.

- A new leader writes the record before it has applied all that its log inherited. So the digest comes from the log and not from its file.
- Each member keeps the digest that its log has reached at each position, like the configuration of the voters. A cut of the log restores the earlier one. One append can hold a change of users and the next record, so the digest runs through the batch.
- A change of users that does not start from the digest reached is refused before it is stored. So is a record with another digest.
- After the redo of a start the file must have the digest of the applied position, or the member does not start. This finds a file that was edited by hand.

The catalog record never changes in a group, so its digest is the same in every record.

## Order against writes

The log is one sequence for all tables. An entry gets its index under the order mutex of the leader, together with its revisions, so the order of the log is also the order of revisions in each table.

| Entries | On the leader | On the other members |
|---|---|---|
| Two writes of one table | In the order of their revisions | Applied in the order of the log |
| A write, then a change of its table | The change closes the table first. It is refused with `no_quorum` if an entry of the table is still undecided | The change waits for the write, and makes it durable before its marker |
| A change, then a write of its table | The write waits until the table opens, and is planned on the new definition | The write waits for the end of the change |
| A change and entries of other tables | They go on | They go on beside the change |
| Two changes | One after another, through one gate | One after another |
| A change of users and writes | No table closes. The right of a write is checked again when its entry is staged, so no write follows the `REVOKE` that forbids it | The right goes when the member applies the change |
| `ENABLE FEATURE` and writes | All tables close, if tables have the feature too | The same |
| Positions of slots | An entry of its own at most every 100 ms, ordered like a write of each of its tables | The same |

An entry names its table by epoch, so the writes before a rename or a swap still find it. The applied position of a member stays before a change until the change has ended, and a read that requires a later [position](READ_POSITIONS.md) waits until then. A restart then repeats what follows it, and the [change marker](SYNCHRONOUS_WRITES.md#the-change-marker) tells it which changes are complete.

## What is not in the log

- The builds of an index before its publication. They are derived data, and a crash forgets them.
- Files. Members checkpoint at different times, and each one makes every change itself.
- Claims of slot consumers and their groups. They are in the memory of the leader and start anew with the next one.
- Local journals of a standalone server, such as `chunkdb.migration.pending`. The entry is the journal.
