# Examples

Run these examples with a fresh data directory and the default server settings to reproduce the table list, revision and options.

```cql docs-check session=main
CREATE TABLE schema_demo (kind u8, name text(16) NULL) CHUNK 2 x 2
SHOW TABLES
DESCRIBE schema_demo
ALTER TABLE schema_demo ADD COLUMN light u4 DEFAULT 15
ALTER TABLE schema_demo RENAME COLUMN name TO label
ALTER TABLE schema_demo ALTER COLUMN kind TYPE u16
ALTER TABLE schema_demo ALTER COLUMN label SET DEFAULT 'none'
ALTER TABLE schema_demo ADD CHECK (kind < 1000)
ALTER TABLE schema_demo DROP CHECK kind_check
ALTER TABLE schema_demo SET var_max_chunk_bytes = 2097152
ALTER TABLE schema_demo DROP COLUMN light
ALTER TABLE schema_demo RENAME TO schema_renamed
CHECK TABLE schema_renamed
DROP TABLE schema_renamed
```

```output
OK
1) schema_demo
table = schema_demo
version = 1
chunk = 2 x 2
large = 8 x 8
epoch = <epoch>
revision = 0
dims = 2
columns:
  kind u8
  name text(16) NULL
options:
  durability_mode = relaxed
  checkpoint_updates = 256
  checkpoint_wal_bytes = 1048576
  wal_group_commit_updates = 8
  checkpoint_compression = none
  var_max_chunk_bytes = 1048576
  feed_buffer_bytes = 67108864
  slot_max_bytes = 1073741824
OK
OK
OK
OK
OK
OK
OK
OK
OK
chunks = 0
damaged = []
OK
```

SHOW TABLES also lists any other tables you have created.

[Table reference index](../TABLES.md)
