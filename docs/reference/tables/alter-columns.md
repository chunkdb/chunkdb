# Changing columns

## Notes

See also [drop, swap, and rename](table-names.md) and [recovering a table](recovery.md).

Changing columns immediately publishes a new schema version; older chunks convert when loaded.
ALTER COLUMN changes block columns only. Chunk columns can be added, dropped and renamed.
Types can change only within their family: integers, floats, text, bytes, or bits.
A DEFAULT changes with its column. CLAMP and TRUNCATE convert it, and any other type change refuses a DEFAULT that does not fit.
Narrowing without USING checks every stored value and refuses the first value that does not fit.
DROP NULL checks every stored value the same way and refuses the first NULL with its block.
While either check runs, writes that the change would refuse are refused already; a restart or RECOVER TABLE drops an interrupted check.
A table restored from a backup taken during a check does not have the check, and keeps the column as it was before it.
SET DEFAULT and DROP DEFAULT change only blocks created later; existing blocks keep their values.
SET REQUIRED applies to new blocks only: existing blocks of a column that is not NULL always hold a value.
You can add REQUIRED without DEFAULT only when no block is present.
For chunk columns, adding REQUIRED without DEFAULT requires no written chunk identity, including retained tombstones.
Block and chunk columns share the table's schema version; changing either domain advances it once.
Chunk metadata uses DEFAULT, otherwise NULL for nullable columns, otherwise zero or empty as its baseline.
A chunk with metadata differing from that baseline is populated even when it has no blocks.

At least one fixed-width column must remain.
A text-only application can use `kind u1 DEFAULT 0` alongside its text column.

Use [Migrations](../migrations/migrate.md) to record repeatable schema changes.

[Table reference index](../TABLES.md)
