# chunkdb 2.0

chunkdb stores two- and three-dimensional grids, such as tile maps and voxel worlds. A table defines the grid's columns and divides it into fixed-size chunks. Each grid cell is a block with typed values. CQL statements address a block, a chunk, or an area by coordinates.

## Install

Run the [Docker image](docs/DOCKER.md), [download or build the server](docs/INSTALL.md), or follow the [native Windows instructions](docs/WINDOWS_NATIVE.md). Use [chunk-cli](https://github.com/chunkdb/chunk-cli) for the interactive shell and scripts. Application clients are available for [Go](https://github.com/chunkdb/chunkdb-go) and [Node.js and TypeScript](https://github.com/chunkdb/chunkdb-js).

## Quick start

Follow the [Docker startup steps](docs/QUICK_START.md#1-start-the-server) to start a local server and check its health. The walkthrough uses Docker and Go 1.25.6 or later.

With a fresh volume, [install chunk-cli and connect using the generated password](docs/QUICK_START.md#2-connect-the-shell).

With an existing volume, export `CHUNKDB_PASSWORD` with your existing administrator password. Replace `admin` in the URI with your existing administrator username if you chose a different one.

```sh
chunk-cli --uri 'chunk://admin@127.0.0.1:4242/' shell
```

Enter these statements at the `chunk>` prompt on a server where `example_grid` does not exist. The output shows versions from a fresh data directory. An existing volume can return higher versions.

```cql docs-check session=main
CREATE TABLE example_grid (kind u8, name text(16) NULL) CHUNK 2 x 2
SET BLOCK 0 0 IN example_grid kind = 1, name = 'grass'
GET BLOCK 0 0 FROM example_grid
```

```output
OK
1
kind = 1
name = 'grass'
```

The write returns the containing chunk's **version**. Read the row and its chunk version with `GET BLOCK 0 0 FROM example_grid WITH VERSION`. To update only if the chunk still has version 1, run `SET BLOCK 0 0 IN example_grid kind = 2 IF VERSION 1` outside a transaction.

## Documentation

- [Data model](docs/DATA_MODEL.md) explains coordinates, types, and schema changes.
- [CQL](docs/CQL.md) introduces the language and links to each statement family.
- [Transactions](docs/TRANSACTIONS.md) shows how to read a consistent snapshot and commit several changes together.
- [Quick start](docs/QUICK_START.md) walks through connecting, writing, reading, and watching a table.
- [Change feed](docs/CHANGE_FEED.md) and [Event journal](docs/EVENT_JOURNAL.md) show how to follow committed changes and keep a copy of them.
- [Operate a server](docs/OPERATIONS.md), [Users and rights](docs/USERS.md), [Backup and restore](docs/BACKUP.md), [Replication groups](docs/REPLICATION_GROUP.md), [Follower tables](docs/REPLICATION.md), [Export metrics](docs/EXPORTER.md), and [Monitoring](docs/MONITORING.md) cover running a server.
- [Read and write behavior](docs/RUNTIME_FLOW.md) summarizes what each statement returns and changes.
- [Durability](docs/DURABILITY_CONTRACT.md), [Compatibility](docs/COMPATIBILITY.md), and [Known limitations](docs/KNOWN_LIMITATIONS.md) describe runtime guarantees and boundaries.
- [Server flags](docs/SERVER_FLAGS.md), [Protocol](docs/PROTOCOL.md), and [Storage format](docs/STORAGE_FORMAT.md) are the detailed references.
- [Upgrade to 2.0](docs/UPGRADING.md) explains how to move data and switch clients.
- [Performance](docs/PERFORMANCE.md) explains how to measure throughput, latency, and cache use.
- [Related data](docs/RELATED_DATA.md) shows how to read chunks across tables at one snapshot, store related values together, and maintain derived tables.

chunkdb uses the [MIT license](LICENSE).
