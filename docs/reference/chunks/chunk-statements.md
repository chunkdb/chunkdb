# Chunk and area statements

## Syntax

```text
GET CHUNK cx cy [cz] FROM table [COLUMNS column, ...]
SET CHUNK cx cy [cz] IN table [COLUMNS column, ...] $1 [IF VERSION version | IF ABSENT] [PUBLISH 'channel' message] [TAG $n] [ID $n]
SET CHUNK cx cy [cz] IN table META column = value [, ...] [IF VERSION version | IF ABSENT] [PUBLISH 'channel' message] [TAG $n] [ID $n]
SET CHUNK cx cy [cz] IN table BLOCKS (edit) [, (edit), ...] [IF VERSION version | IF ABSENT] [PUBLISH 'channel' message] [TAG $n] [ID $n]
SET CHUNKS IN table (cx cy [cz] $n [IF VERSION version | IF ABSENT]) [, ...] [TAG $n]
SET selection IN table column = expression [, ...] [WHERE condition] [RETURNING [OLD | NEW] (* | column, ...)] [TAG $n]
DELETE selection FROM table [WHERE condition] [RETURNING [OLD] (* | column, ...)] [TAG $n]
GET selection FROM table [COLUMNS column, ...] [WITH SCHEMA] [LIMIT n] [AFTER cx cy [cz]]
    [SCALE k USING MAX | MIN | MODE | FIRST | ANY] [WHERE condition] [ALLOW SCAN]
SCAN CHUNKS FROM table [RANGE n] [selection] [AFTER cx cy [cz]] [LIMIT count] [SINCE revision] [WHERE condition] [WITH DATA]
    [COLUMNS column, ...]
COMPACT TOMBSTONES table [RANGE n] BEFORE revision
SHOW TABLE STATS table [RANGE n]

selection:
    AREA cx0 cy0 [cz0] TO cx1 cy1 [cz1]
    AREA AROUND cx cy [cz] RADIUS radius [WITHIN cx0 cy0 [cz0] TO cx1 cy1 [cz1]]
    BLOCKS x0 y0 [z0] TO x1 y1 [z1]

edit:
    SET x y [z] column = value [, ...]
    DELETE x y [z]
```

GET, SCAN CHUNKS and SHOW TABLE STATS need READ on the table; SHOW TABLE STATS also accepts MONITOR. SET and DELETE need WRITE. COMPACT TOMBSTONES needs ADMIN.

## Arguments

- `cx`, `cy`, `cz`: signed chunk coordinates, from -9223372036854775808 to 9223372036854775807, rather than block coordinates.
- Supply exactly the table's number of axes, including when `cz` is zero.
- `TO`: inclusive opposite corner; endpoints must be ordered on every axis.
- `RADIUS`: distance in chunks from zero through 9223372036854775807. The area contains coordinates whose sum of squared active-axis offsets is at most radius².
- `WITHIN`: keep only the chunks of an AREA AROUND inside this box of chunk coordinates, corners included and ordered on every axis. Only these chunks count toward the limits and join a transaction's read set. If no chunk is left, the statement selects nothing and succeeds, except that COPY and MOVE [check the whole ball first](copy-area.md). Give the lowest or highest coordinate where an axis has no bound.
- `BLOCKS`: the blocks from one corner to the other in block coordinates, inclusive and ordered on every axis; it covers the chunks that hold any of them and keeps only these blocks of each.
- `COLUMNS`: a block-column projection in requested order; chunk metadata remains complete.
- `WITH SCHEMA`: return `[schema_version, result]` for either an array or a page, including when no chunks match.
- `$1`: a [chunk form](../../protocol/chunk-form.md#chunk-form) supplied through your client. It must match the COLUMNS projection when given.
- `IF VERSION`: a literal unsigned 64-bit version checked for equality against the destination chunk's current version.
- `IF ABSENT`: require an unpopulated destination, including a retained empty chunk; conditions are unavailable inside transactions.
- `META`: update named chunk columns atomically, preserving blocks and unnamed metadata.
- `AFTER`: exclude this position and all earlier positions in coordinate order. The position can lie outside the area.
- `LIMIT`: requested cells per area page, or maximum positions per scan page. The scan range is 1 through 1024 and its default is 1024.
- `SCALE k USING`: return each chunk downsampled by k with the named reduction; see [Downsampled areas](downsampled-areas.md#downsampled-areas).
- `AREA`: in SCAN CHUNKS, list only the chunks inside the range or ball, in the same order.
- `AREA` and `AREA AROUND` must immediately follow the table name in SCAN CHUNKS.
- `BLOCKS` in SCAN CHUNKS can stand anywhere among the trailing options and excludes an AREA selector. COLUMNS can be parenthesized there.
- `SINCE`: include current identities with producing revisions greater than this value, including retained deletions.
- `WHERE`: keep only blocks for which a [condition](../../cql/conditions.md#conditions) is true; see [Filter a scan](examples.md#filter-a-scan).
- `ALLOW SCAN`: for rectangular GET BLOCKS with TO and WHERE. Rectangles covering at most 16 chunks use a coordinate scan. For larger rectangles, `block_value_lookup=true` or ALLOW SCAN lets the server select a [qualifying index](../blocks/block-value-lookups.md). Leaving the option off and omitting ALLOW SCAN uses a coordinate scan. With the option on, omitting ALLOW SCAN requires a usable index within the page bounds. The server returns INVALID_ARGUMENT with `reason=no_index` if no index qualifies, `reason=index_unavailable` if the selected index is unavailable, or `reason=index_candidate_limit` if the plan exceeds a page bound. LIMIT bounds the requested cells on a page.
- A rectangular index plan rechecks candidates inside the requested page. Equality and IN can restrict index seeks to the page's coordinate bounds. A plan can examine up to 16,384 positions, admit up to 4,096 candidates and read up to 64 candidate chunks. ALLOW SCAN permits coordinate fallback when a bound is reached or an index is unavailable. Indexed and scanned pages both return chunk forms in coordinate order. [EXPLAIN](../blocks/explain.md) reports the choice without reading.
- With WHERE or BLOCKS, each form holds only the matching blocks, and GET and scans without SINCE omit chunks with no matching blocks.
- `WITH DATA` appends a chunk form or null to each scan row. COLUMNS in SCAN CHUNKS requires it.
- `PUBLISH` publishes a message in the write's commit as for [blocks](../blocks/publish.md#publish). For example, use `$2` for the message when `$1` is the chunk form. Frames bind by parameter number.
- `TAG $n` supplies the commit's [write tag](../../protocol/write-tags.md#write-tags) as a parameter of 0 to 256 bytes.
- `ID $n` lets you send the write again safely: a repeat returns the first revision without writing. See [Request IDs](../../protocol/request-ids.md).

## Returns

- GET CHUNK returns a binary form. The CLI summarizes version, schema version, commit time and presence. `--blocks` adds individual values.
- Unwritten chunk: `NULL`, with no version token.
- SET CHUNK returns the destination version outside a transaction and null for a staged write. The input's version and time do not select the committed identity.
- [Area writes and SET CHUNKS](area-writes.md) return counts of changed chunks and blocks, the new versions and any requested rows. Each statement commits as a unit.
- GET AREA and GET BLOCKS with TO return `[cx, cy, form]` rows, with `cz` between `cy` and `form` in 3D. Rows are in lexicographic coordinate order. Populated chunks include metadata-only chunks unless WHERE or BLOCKS leaves them out.
- SCAN CHUNKS: `chunks`, `more`, `epoch`, `position`, and `retained_deletion_floor`; with WHERE or BLOCKS, `after` follows `more`.
- Each scan row contains the active chunk coordinates and the version used by IF VERSION, followed by a form or null when WITH DATA is present.
- For a written chunk in an ordinary table, the returned version is its producing revision or the table's name floor, whichever is higher.
- For a written chunk in a follower, the returned version is the primary's producing revision.
- Scan rows ascend by cx, then cy, then cz, within a page and across pages continued AFTER.
- With WHERE or BLOCKS, continue AFTER the returned `after` while `more` is true, since a page may return no rows.
- In other scans, continue AFTER the last returned coordinate while `more` is true.
- On a server started with `--read-only`, `position` is null.
- On a writer, use the first page's `epoch` and `position` in `WATCH table AFTER epoch revision` to follow later changes. See [Resume a consumer](../../FEED_RESUME.md).
- COMPACT TOMBSTONES: the retained-deletion floor after completion.
- SHOW TABLE STATS: `epoch`, nullable completed `revision`, `dims`, `chunks`, `present_blocks`, retained `tombstones`, `retained_deletion_floor`, `loaded_chunks`, `cache_bytes`, `history_bytes`, `open_transactions`, `files`, `disk_bytes`, `image_bytes`, `wal_bytes`, `archive_bytes`, `index_bytes`, `slots`, `watches`, `feed_bytes`, nullable `wal_archive_bytes`, and `wal_archive_state`.

## Notes

SET CHUNK with a full form replaces both column domains, including text and bytes.
A projected write replaces presence and selected block columns while preserving metadata.
Continuing blocks retain unnamed values; newly present blocks initialize them from defaults, NULL, or zero. A write that adds blocks must include every REQUIRED block column without a default.
Absent positions lose all block values.
The form's schema must match the table, and its projected flag and descriptors must match the requested columns.

Deleting every block leaves a written empty chunk with a version.
Collection preserves its producing version and time in a durable tombstone.
An active transaction keeps its earlier snapshot within the [Transactions](../../TRANSACTIONS.md#limits) bounds.
Reading an unwritten chunk leaves it unwritten.

Plain area reads and scan pages do not share a snapshot.

Use [BEGIN READ ONLY](../../TRANSACTIONS.md#read-only-transactions) for one snapshot across tables and scan pages. SCAN CHUNKS in that snapshot excludes SINCE.

[Chunk and area reference index](../CHUNKS.md)
