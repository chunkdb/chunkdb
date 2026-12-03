# Compatibility within 2.x

Within 2.x, later servers keep the existing protocol 3 and CQL behavior and read valid data written by earlier 2.x releases. The protocol and on-disk formats grow by addition. Breaking changes wait for 3.0.

## Protocol

A release can add HELLO capabilities and options, statements and clauses, map keys, trailing array elements, push kinds, and error codes or fields. Existing statements, types, array positions and meanings stay valid. Selecting a different reply form requires an explicit clause or an applied session option.

Check HELLO `features` before using an optional capability and `options` to confirm a requested setting. The server reports unrecognized options in `not_applied` with `reason=unknown_option`. A recognized option can also be unapplied, such as `default_tag` when the directory feature is disabled. The server returns UNKNOWN_COMMAND or SYNTAX for syntax it does not recognize when it can drain the request's parameter frames. Clients skip unfamiliar map keys, trailing array elements and push kinds, and classify unknown error codes as fatal. See [Connect a client](compatibility/connect-a-client.md).

Authenticated replication peers check for `log_fetch` in the `REPLICATION HELLO` reply before issuing fetch during a rolling upgrade. [Peer log fetch](protocol/replication-group.md#fetch-committed-log-entries)

### Unknown column types

If DESCRIBE reports an unfamiliar column type, retain its type name and read that column's non-null values as raw bytes. Continue decoding the rest of the schema and the known columns normally.

## On-disk formats

A release can add optional fields, sections and records using feature masks. An unknown `incompat` bit prevents opening the affected data, even if the feature has written no records. An unknown `ro_compat` bit permits read-only opening. An unknown `compat` bit permits opening, and a writer that lacks the extension may discard it. Use `incompat` for data that requires the feature to be read correctly and `ro_compat` when only writing requires it. Readers skip unknown types only where the format permits it and still check bounds and checksums. See [Open stored data](compatibility/open-stored-data.md) and [Feature flags and manifests](storage-format/feature-flags.md).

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
