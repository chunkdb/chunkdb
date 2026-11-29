# WAL archive compatibility

Starting a writer with `--archive-dir` or `--archive-command` durably enables the opt-in `wal_archive` bit at startup without a separate CQL command. The bit remains set when archiving stops. Take the rollback backup before the first startup with either flag if you need to return to a binary without archive support. See [WAL archive](../SERVER_FLAGS.md#wal-archive).

Enable `wal_archive_time` explicitly and restart with the same archive configuration to publish time certificates. The bit remains set when archiving stops.

Archive restore by exact seal accepts format 3 and newer. Revision restore needs a format-4 or newer anchor. Time restore needs a fresh directory backup taken after a format-5 seal. A tool that lacks `wal_archive_time` cannot open directories or backups that record it.

Before shipping its first covered seal, the writer durably upgrades the local archive session. A format-3 writer refuses to resume that session with either archive option. Starting without archiving ends the chain and allows an older writer if it supports all recorded directory features.
