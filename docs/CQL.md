# CQL

CQL reads and changes chunkdb grids by coordinate. Keywords are case-insensitive. Block, chunk, and area reads, AGGREGATE, SCAN CHUNKS, and DELETE use `FROM` before the table name. SET uses `IN`. Enter one statement per line without a trailing semicolon.
Within a [MIGRATE unit](reference/migrations/migrate.md), separate its steps with semicolons on that same line.

## Contents

- <a name="try-the-statement-families"></a>[Try the statement families](cql/statement-families.md) · <a name="create-write-and-read-a-grid"></a>[Create, write, and read a grid](cql/statement-families.md#create-write-and-read-a-grid) · <a name="use-a-snapshot-update-the-table-and-inspect-the-server"></a>[Use a snapshot, update the table, and inspect the server](cql/statement-families.md#use-a-snapshot-update-the-table-and-inspect-the-server)
- <a name="names-values-and-options"></a>[Names, values, and options](cql/names-values-and-options.md)
- [Versions and positions](cql/versions-and-positions.md) · [AFTER before a statement](protocol/read-positions.md#require-a-position)
- [Area writes and SET CHUNKS](reference/chunks/area-writes.md)
- [Copy and move areas](reference/chunks/copy-area.md)
- [Slot member statements](cql/slot-members.md)
- <a name="conditions"></a>[Conditions](cql/conditions.md)
- [APPLY](reference/feed/apply.md) · [APPLY GROUP](reference/feed/apply.md#apply-group) · [APPLY CATALOG and SHOW APPLIED CATALOG](reference/feed/apply.md#apply-catalog)
