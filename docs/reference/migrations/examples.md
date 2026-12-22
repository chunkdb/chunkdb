# Examples

Run as the first administrator `admin` on a fresh server. Dropping the table would leave the recorded migration names in place.

```cql docs-check session=main
MIGRATE 'migration_demo_table' CREATE TABLE migration_demo (kind u8) CHUNK 2 x 2
MIGRATE 'migration_demo_table' CREATE TABLE migration_demo (kind u8) CHUNK 2 x 2
MIGRATE 'migration_demo_label' ALTER TABLE migration_demo ADD COLUMN label text(16) NULL
MIGRATE 'migration_demo_levels' ALTER TABLE migration_demo ADD COLUMN level u8 NULL; ALTER TABLE migration_demo ADD COLUMN rank u8 NULL
MIGRATE 'migration_demo_levels' ALTER TABLE migration_demo ADD COLUMN level u8 NULL; ALTER TABLE migration_demo ADD COLUMN rank u8 NULL
SHOW MIGRATIONS
```

```output
applied
skipped
applied
applied
skipped
1)
  name = migration_demo_table
  applied_ms = <time-ms>
  user = admin
  statement = CREATE TABLE migration_demo (kind u8) CHUNK 2 x 2
  outcome = applied
  steps = [CREATE TABLE migration_demo (kind u8) CHUNK 2 x 2]
2)
  name = migration_demo_label
  applied_ms = <time-ms>
  user = admin
  statement = ALTER TABLE migration_demo ADD COLUMN label text(16) NULL
  outcome = applied
  steps = [ALTER TABLE migration_demo ADD COLUMN label text(16) NULL]
3)
  name = migration_demo_levels
  applied_ms = <time-ms>
  user = admin
  statement = ALTER TABLE migration_demo ADD COLUMN level u8 NULL; ALTER TABLE migration_demo ADD COLUMN rank u8 NULL
  outcome = applied
  steps = [ALTER TABLE migration_demo ADD COLUMN level u8 NULL, ALTER TABLE migration_demo ADD COLUMN rank u8 NULL]
```

SHOW MIGRATIONS also lists the other recorded migrations within your rights.

[Migration reference index](../MIGRATIONS.md)
