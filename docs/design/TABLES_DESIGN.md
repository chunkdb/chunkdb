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

Migration requests admit table and slot metadata steps alongside grants for the same table. A grant-only unit binds one grant target and replaces the users file once. The table-bound redo journal identifies one epoch and carries before and after images for the changed metadata. It carries the ledger after-image as its last participant. After a decision survives a crash, startup validates and replays every participant before opening tables. `SHOW MIGRATIONS` reads the ledger under catalog serialization, which keeps a unit out of the listing until completion and prevents ledger reads while migration recovery is required.

The parser refuses data statements, and catalog validation refuses metadata steps with different table names or grant targets before staging. The [commit group record](COMMIT_GROUP_FORMAT.md) describes chunk WAL members and per-table results. Schema, slots, and users are outside that member format. Directory owners currently stay inactive, and a transaction that reads several tables still publishes through one write table's intent.

An atomic data migration depends on [active group publication and recovery](COMMIT_GROUP_RECOVERY.md). The durable group outcome must identify the migration and its exact statement, with evidence retained until its ledger record is durable. Recovery must resolve the group before exposing tables or the ledger, and backup must capture the resolved outcome. An independent metadata redo decision cannot establish that a data group committed.
