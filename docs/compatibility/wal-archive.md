# WAL archive compatibility

Starting a writer with `--archive-dir` or `--archive-command` durably enables the opt-in `wal_archive` bit at startup without a separate CQL command. The bit remains set when archiving stops. Take the rollback backup before the first startup with either flag if you need to return to a binary without archive support. See [WAL archive](../SERVER_FLAGS.md#wal-archive).

Enable `wal_archive_time` explicitly and restart with the same archive configuration to publish time certificates. The bit remains set when archiving stops.

Archives use seal format 6. The formats of development builds before 2.0 are not read: the writer starts a new chain, which needs a new backup and an archive directory without the old seals. Time restore needs a fresh directory backup taken after a seal with certified time bounds. A tool that lacks `wal_archive_time` cannot open directories or backups that record it.

Starting without archiving ends the chain. The writer still needs support for the directory's recorded features.
