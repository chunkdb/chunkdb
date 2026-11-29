# Table stats in the protocol

SHOW TABLE STATS returns a map that includes `present_blocks` as an unsigned integer. It counts present block positions across the table, including present blocks with zero or NULL values. Each transaction publishes its changes to `chunks` and `present_blocks` together. See [Table stats](../reference/chunks/table-stats.md#table-stats) for the other fields.

The table stats map has 22 entries. `epoch` and `wal_archive_state` are bulk strings. `revision` and `wal_archive_bytes` are unsigned integers or null. The other fields are unsigned integers. `archive_bytes` retains its local feed archive meaning. `wal_archive_bytes` comes from the archiver's last complete observation of continuous archive WALs at the directory destination or in local command staging. `wal_archive_state` is `disabled`, `available` or `unavailable`. Only `available` carries a numeric `wal_archive_bytes`, which is zero for an empty archive.
