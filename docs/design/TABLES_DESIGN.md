# Table catalog
The [CQL reference](../CQL.md) defines commands and the [storage reference](../storage-format/directory-layout.md) defines directory publication.

## Catalog and identity

One data-directory manifest identifies the directory; each named table has its own manifest, store identity, geometry, schema, clocks and artifacts.
Table names and directory entries are validated before opening.
The catalog leases a table while a statement uses it, preventing concurrent drop or reopen.
Cache and WAL-stream limits are shared across tables; persistence and revision order remain per table.

## Publication and recovery

CREATE TABLE builds a complete staged directory and publishes it with exclusive rename and parent-directory syncs.
DROP TABLE raises the version floor, drains statements and moves the table into the dropped directory before deletion.
Writer startup resolves pending migrations before interrupted table cleanup and table opening.
It does not create an implicit table when the catalog is empty.
Read-only processes open the existing catalog without cleanup and must reopen to discover new tables.

## Schema admission

Ordinary ALTER/DROP drain exclusive table access before acquiring catalog serialization, sharing that admission order with migrations.
Named migration preparation releases catalog serialization while draining table work, then rechecks health and identity after admission.
The metadata gate serializes named migrations against backup metadata capture; per-table exclusive admission serializes ordinary DDL against pinning that table.
A failed durable decision fences new catalog work until writer recovery.
User metadata locks are acquired only after table admission and released before unrelated waits.
See [backup design](BACKUP_DESIGN.md) and [durability](../DURABILITY_CONTRACT.md).

## Migration units

Migration units take the DDL locks of all existing members in table name order, then drain leases in that order without holding catalog serialization. Under catalog serialization they recheck the name, every table identity and the migration health fence. Steps use the current private manifest and slot records of their own table. All grants share one users image. A grant-only unit binds one grant target.

`CommitMigrationUnit` takes the complete prepared set. For several tables it syncs a [version-3 preparation](../storage-format/named-migrations.md), then publishes one exact ledger append. Completion closes the old stores, publishes each member's metadata and reopens all stores before resuming service. Startup uses the same images and validates every member before redo. The writer serializes `SHOW MIGRATIONS` with completion. Independent readers check for pending work after reading the ledger and recheck its record count across startup.

The parser refuses data statements. The [commit group record](COMMIT_GROUP_FORMAT.md) describes chunk WAL members and per-table results. Schema, slots, and users are outside that member format. A COMMIT over several tables decides through the [synced transaction slot](../storage-format/transaction-intents.md#cross-table-decisions), and the retained journal's owner stays inactive.

A pending slot and a pending migration never share a table. A unit drains the leases a COMMIT holds until it retires its slot, and refuses a table that a failed group left fenced. A migration that awaits recovery stops later transactions. Startup therefore settles migrations first and the slot after them, and the group finds the names, epochs and schemas it recorded.

An atomic data migration needs a group decision that covers both chunks and metadata, which the slot does not carry. See [group recovery](COMMIT_GROUP_RECOVERY.md). The durable group outcome must identify the migration and its exact statement, with evidence retained until its ledger record is durable. Recovery must resolve the group before exposing tables or the ledger, and backup must capture the resolved outcome. An independent metadata redo decision cannot establish that a data group committed.
