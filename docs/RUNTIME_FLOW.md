# Read and write behavior

You address blocks by block coordinates and chunks or areas by chunk coordinates.
A table's chunk geometry determines which blocks belong together.

## Reads

- An absent block returns NULL; a present block follows its column types.
- An unwritten chunk returns NULL without a version token.
- Reading an unwritten chunk does not reserve a revision or advance the completed write frontier.
- GET CHUNK can return a written empty chunk after its blocks are deleted.
- GET AREA and ordinary SCAN CHUNKS include populated chunks. A chunk with only non-default chunk metadata also counts as populated. WHERE and BLOCKS can restrict results to chunks with matching blocks.
- SCAN CHUNKS SINCE includes retained deletions. WITH DATA returns null for a deleted chunk or a changed chunk with no blocks matching the filter.
- Area reads need a transaction, and scan pages a `BEGIN READ ONLY` transaction, to share one consistent snapshot.

## Writes

- Values and conditional versions are checked before changing data.
- SET BLOCK changes the named columns and can stamp [commit-time columns](reference/tables/commit-time.md). Other values of an existing block remain.
- A full SET CHUNK form replaces both column domains. COLUMNS replaces presence and the selected block columns while preserving chunk metadata and unselected values of continuing blocks. META changes the named chunk columns while preserving blocks. Form writes reject a mismatched schema version.
- A version is an equality token for the whole chunk, including changes to other blocks.
- SET CHUNK BLOCKS applies a list of edits to distinct blocks in one chunk. Ordinary write durability follows the table's configured mode.

## Metadata and streams

ALTER can wait for running table statements before publishing a schema change.
A failure leaving the table unavailable fences it until RECOVER TABLE or a writer restart.
Named migrations record one or more metadata steps and their completion together.

WATCH streams committed changes in revision order; slot watches deliver only durable changes.
A multi-table backup takes one common cut and records each copied table's completed revision.
SHOW METRICS returns Prometheus text to a user with MONITOR or ADMIN on `*`.

See [CQL reference](CQL.md), [Transactions](TRANSACTIONS.md), [Change feed](CHANGE_FEED.md), and [Durability](DURABILITY_CONTRACT.md).
