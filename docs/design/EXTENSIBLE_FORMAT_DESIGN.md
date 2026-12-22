# Extensible storage

Every file of the server uses this model. The [storage reference](../STORAGE_FORMAT.md) defines the bytes and [compatibility](../COMPATIBILITY.md) the promise.

## Feature admission

The data-directory manifest protects directory-level features and each table manifest protects its own artifacts.
Both carry three flag sets. An unknown `incompat` flag refuses opening. An unknown `ro_compat` flag permits read-only opening only. An unknown `compat` flag is ignored and kept.
An artifact's flags must be a subset of its manifest's flags.
A reader can skip an unknown entry after it checked bounds and checksum, and only when a feature flag that the reader does not know covers it. Otherwise the entry is corruption.
Compatible data must be safe to discard when a writer rewrites an artifact.

## Typed extension points

Manifest options use typed length and value entries.
Images have an ordered section directory with raw sizes and checksums. Compression does not change the checksum of the state.
WAL frames carry typed metadata fields and records, each with explicit bounds.
The schema history translates images and frames from their recorded schema version to the current columns.

## Current identities

The directory manifest is CKDM version 2 and the table manifest is CKMF version 5.
[Incompatibility bits](../compatibility/incompatibility-bits.md) lists every feature bit with its owner.
A record's format number says nothing about the product version.
An unsupported layout is refused, not converted in place.
