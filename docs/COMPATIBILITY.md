# Compatibility within 2.x

The 2.0 protocol, CQL statements, on-disk format and durability guarantees grow additively throughout 2.x. A later 2.x server supports the 2.0 client surface and reads valid 2.0 data. An incompatible change requires 3.0.

## Contents

- <a name="connect-a-client"></a>[Connect a client](compatibility/connect-a-client.md)
- <a name="open-stored-data"></a>[Open stored data](compatibility/open-stored-data.md)
- <a name="enable-a-feature"></a>[Enable a feature](compatibility/enable-a-feature.md)
- [Incompatibility bits and rollback backups](compatibility/incompatibility-bits.md)
- [Secondary index compatibility](compatibility/secondary-indexes.md)
- [Slot and migration compatibility](compatibility/slots-and-migrations.md)
- <a name="restore-and-resume"></a>[Restore and resume](compatibility/restore-and-resume.md)
- [WAL archive compatibility](compatibility/wal-archive.md)
- <a name="stable-boundaries"></a>[Stable boundaries](compatibility/stable-boundaries.md)
