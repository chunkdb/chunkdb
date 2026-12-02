# Upgrade to chunkdb 2.0

Chunkdb 2.0 rejects 1.x data directories and has no in-place conversion or restore for their files. Some development builds also wrote incompatible formats. Keep a copy of the source data and read it with a server that supports its format.

1. Stop writes to the source and keep it available for a consistent logical export. Read the tables and occupied coordinates through a client that supports the source server.
2. Start 2.0 with a separate, empty data directory. Recreate table schemas, users and grants. For a grid of fixed-width bit strings, create a block column of type `bits(N)` with the source width. Import each present block at its original coordinates, including blocks whose value is zero. Check the resulting tables before switching applications.
3. Switch applications and scripts to [CQL and protocol 3](PROTOCOL.md). Use clients that speak `HELLO 3` and authenticate with a user and password over SCRAM. Replace token flags and environment variables with the [2.0 authentication settings](SERVER_FLAGS.md#connection-and-authentication). Table statements name a table explicitly.
4. Read fresh chunk versions before issuing conditional writes and rebuild feed consumers from the new tables. The import creates new epochs and revisions.

See [Install](INSTALL.md), [Quick start](QUICK_START.md) and [Compatibility within 2.x](COMPATIBILITY.md).
