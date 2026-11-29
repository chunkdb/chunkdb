# GET CHUNK, SET CHUNK, GET AREA, GET BLOCKS, SCAN CHUNKS, COMPACT TOMBSTONES, SHOW TABLE STATS

You read or replace whole chunks and find populated chunks in an area.
A chunk groups the fixed rectangle or cuboid of blocks specified by its table.

## Examples

These examples create `chunk_demo`; use a server where that table does not exist.

```cql docs-check session=main
CREATE TABLE chunk_demo (kind u8) CHUNK 2 x 2
SET BLOCK 0 0 IN chunk_demo kind = 1
--blocks GET CHUNK 0 0 FROM chunk_demo
--blocks GET AREA 0 0 TO 0 0 FROM chunk_demo
GET AREA AROUND 0 0 RADIUS 0 FROM chunk_demo
SCAN CHUNKS FROM chunk_demo LIMIT 1
```

```output
OK
1
version = 1
schema_version = 1
commit_time_ms = <time-ms>
present = 1 of 4 blocks
block 0 0
  kind = 1
chunk 0 0
  version = 1
  schema_version = 1
  commit_time_ms = <time-ms>
  present = 1 of 4 blocks
  block 0 0
    kind = 1
chunk 0 0
  version = 1
  schema_version = 1
  commit_time_ms = <time-ms>
  present = 1 of 4 blocks
chunks:
  1) [0, 0, 1]
more = false
epoch = <epoch>
position = 1
retained_deletion_floor = 0
```

To replace a chunk through the CLI, save its complete binary form, then supply it as input:

```sh docs-check-shell
chunk-cli --uri "$CHUNKDB_URI" --out "$EXAMPLE_DIR/chunk.bin" "GET CHUNK 0 0 FROM chunk_demo"
chunk-cli --uri "$CHUNKDB_URI" --in "$EXAMPLE_DIR/chunk.bin" 'SET CHUNK 1 0 IN chunk_demo $1'
```

```output
wrote 105 bytes to <example-dir>/chunk.bin
2
```

`EXAMPLE_DIR` is a writable directory you choose.
Client APIs can construct a chunk form directly.

A three-dimensional table uses three coordinates for both blocks and chunks:

```cql docs-check session=main
CREATE TABLE volume_demo (kind u8) CHUNK 2 x 2 x 2 CHUNK COLUMNS (owner u8 DEFAULT 0)
SET CHUNK 0 0 0 IN volume_demo META owner = 7
SET BLOCK 1 1 1 IN volume_demo kind = 3
GET BLOCK 1 1 1 FROM volume_demo
```

```output
OK
1
2
kind = 3
```

The metadata write populates the chunk before any block exists.

## Syntax

```text
GET CHUNK cx cy [cz] FROM table [COLUMNS column, ...]
SET CHUNK cx cy [cz] IN table [COLUMNS column, ...] $1 [IF VERSION version | IF ABSENT] [PUBLISH 'channel' message] [TAG $n]
SET CHUNK cx cy [cz] IN table META column = value [, ...] [IF VERSION version | IF ABSENT] [PUBLISH 'channel' message] [TAG $n]
SET CHUNK cx cy [cz] IN table BLOCKS (edit) [, (edit), ...] [IF VERSION version | IF ABSENT] [PUBLISH 'channel' message] [TAG $n]
GET selection FROM table [COLUMNS column, ...] [WITH SCHEMA] [LIMIT n] [AFTER cx cy [cz]]
    [SCALE k USING MAX | MIN | MODE | FIRST | ANY] [WHERE condition] [ALLOW SCAN]
SCAN CHUNKS FROM table [selection] [AFTER cx cy [cz]] [LIMIT count] [SINCE revision] [WHERE condition] [WITH DATA]
    [COLUMNS column, ...]
COMPACT TOMBSTONES table BEFORE revision
SHOW TABLE STATS table

selection:
    AREA cx0 cy0 [cz0] TO cx1 cy1 [cz1]
    AREA AROUND cx cy [cz] RADIUS radius
    BLOCKS x0 y0 [z0] TO x1 y1 [z1]

edit:
    SET x y [z] column = value [, ...]
    DELETE x y [z]
```

## Arguments

- `cx`, `cy`, `cz`: signed chunk coordinates, from -9223372036854775808 to 9223372036854775807, rather than block coordinates.
- Supply exactly the table's number of axes, including when `cz` is zero.
- `TO`: inclusive opposite corner; endpoints must be ordered on every axis.
- `RADIUS`: distance in chunks from zero through 9223372036854775807. The area contains coordinates whose sum of squared active-axis offsets is at most radius².
- `BLOCKS`: the blocks from one corner to the other in block coordinates, inclusive and ordered on every axis; it covers the chunks that hold any of them and keeps only these blocks of each.
- `COLUMNS`: a block-column projection in requested order; chunk metadata remains complete.
- `WITH SCHEMA`: return `[schema_version, result]` for either an array or a page, including when no chunks match.
- `$1`: a chunk form supplied through your client. It must match the COLUMNS projection when given. See [Protocol](../PROTOCOL.md#chunk-form).
- `IF VERSION`: a literal unsigned 64-bit version checked for equality against the destination chunk's current version.
- `IF ABSENT`: require an unpopulated destination, including a retained empty chunk; conditions are unavailable inside transactions.
- `META`: update named chunk columns atomically, preserving blocks and unnamed metadata.
- `AFTER`: exclude this position and all earlier positions in coordinate order.
- `LIMIT`: requested cells per area page, or maximum positions per scan page. The scan range is 1 through 1024 and its default is 1024.
- `SCALE k USING`: return each chunk downsampled by k with the named reduction; see [Downsampled areas](#downsampled-areas).
- `AREA`: in SCAN CHUNKS, list only the chunks inside the range or ball, in the same order.
- AREA and AREA AROUND must immediately follow the table name in SCAN CHUNKS.
- SCAN CHUNKS accepts BLOCKS among its trailing options, with no AREA selector. Its COLUMNS can be parenthesized.
- `SINCE`: include current identities with producing revisions greater than this value, including retained deletions.
- `WHERE`: keep only blocks for which a [condition](../CQL.md#conditions) is true; see [Filter a scan](#filter-a-scan).
- `ALLOW SCAN`: only for GET BLOCKS with TO and WHERE. The server scans rectangular selectors covering at most 16 chunks. Sessions using `HELLO 3 WITH block_value_lookup=true` need a [qualifying index](BLOCKS.md#find-blocks-by-value) or ALLOW SCAN for larger selectors. Existing sessions use coordinate scans for their previous syntax. LIMIT bounds the requested cells on a page.
- A rectangular index plan seeks equality and IN within the requested page’s coordinate bounds. It can examine up to 16,384 positions, admit up to 4,096 candidates and read up to 64 candidate chunks. ALLOW SCAN permits coordinate fallback when a bound is reached or an index is unavailable. Indexed and scanned pages both return chunk forms in coordinate order.
- With WHERE or BLOCKS, each form holds only the matching blocks, and GET and scans without SINCE omit chunks with no matching blocks.
- `WITH DATA` appends a chunk form or null and is required with scan COLUMNS.
- `PUBLISH` publishes a message in the write's commit as for [blocks](BLOCKS.md#publish). For example, use `$2` for the message when `$1` is the chunk form. Frames bind by parameter number.
- `TAG $n` supplies the commit's [write tag](../PROTOCOL.md#write-tags) as a parameter of 0 to 256 bytes.

## Returns

- GET CHUNK returns a binary form. The CLI summarizes version, schema version, commit time and presence. `--blocks` adds individual values.
- Unwritten chunk: `NULL`, with no version token.
- SET CHUNK: destination chunk version; the input's version and time do not select the committed identity.
- GET AREA and GET BLOCKS with TO return `[cx, cy, form]` rows, with `cz` between `cy` and `form` in 3D. Rows are in lexicographic coordinate order. Populated chunks include metadata-only chunks unless WHERE or BLOCKS leaves them out.
- SCAN CHUNKS: `chunks`, `more`, `epoch`, `position`, and `retained_deletion_floor`; with WHERE or BLOCKS, `after` follows `more`.
- Each scan row contains the active chunk coordinates and the version used by IF VERSION, followed by a form or null when WITH DATA is present.
- For a written chunk in an ordinary table, the returned version is its producing revision or the table's name floor, whichever is higher.
- For a written chunk in a follower, the returned version is the primary's producing revision.
- Scan rows ascend by cx, then cy, then cz, within a page and across pages continued AFTER.
- With WHERE or BLOCKS, continue AFTER the returned `after` while `more` is true, since a page may return no rows.
- In other scans, continue AFTER the last returned coordinate while `more` is true.
- On a server started with `--read-only`, `position` is null.
- Pass the first page's `epoch` and `position` to WATCH AFTER to follow later changes; see [Resume a consumer](../FEED_RESUME.md).
- COMPACT TOMBSTONES: the retained-deletion floor after completion.
- SHOW TABLE STATS: `epoch`, nullable completed `revision`, `dims`, `chunks`, `present_blocks`, retained `tombstones`, `retained_deletion_floor`, `loaded_chunks`, `cache_bytes`, `history_bytes`, `open_transactions`, `files`, `disk_bytes`, `image_bytes`, `wal_bytes`, `archive_bytes`, `index_bytes`, `slots`, `watches`, `feed_bytes`, nullable `wal_archive_bytes`, and `wal_archive_state`.

## Errors

| Error | When | What to do |
| --- | --- | --- |
| NO_TABLE | The table is absent or inaccessible. | Create it or request access. |
| PERMISSION_DENIED | You lack READ or WRITE. | Request access. |
| SCHEMA_MISMATCH | Your chunk uses another schema version. | Read DESCRIBE and encode again. |
| VERSION_MISMATCH | The destination version differs, or IF ABSENT found it populated. The reply includes `current`. | Read it again and recompute. |
| INVALID_ARGUMENT | The geometry, values, or arguments are invalid. | Check the table and syntax. |
| INVALID_ARGUMENT | You run SET CHUNK on a server started with `--read-only`. | Run it on a server started without `--read-only`. |
| SYNTAX | SCAN CHUNKS uses SINCE with WHERE or BLOCKS and omits WITH DATA, or has a condition that does not parse. | Add WITH DATA and check the [condition rules](../CQL.md#conditions). |
| INVALID_ARGUMENT | WHERE names an unknown column, mixes types, has a parameter with no column to take its type from or of the wrong size, or divides an integer by zero. | Check DESCRIBE and the condition. |
| INVALID_ARGUMENT | SCALE does not divide every chunk side, or a column type does not accept the reduction. | Choose another factor, reduction or COLUMNS. |
| INVALID_ARGUMENT | An unpaged area exceeds the requested-cell limit, or the page LIMIT or AFTER is invalid for the selector. | Check the page arguments or read smaller areas. |
| OUT_OF_RANGE | The encoded area reply exceeds its limit, or the first scan candidate exceeds the scan's data budget. | Read a smaller area or scan with a narrower result. |
| INVALID_ARGUMENT | Encoded scan rows exceed the scan reply byte limit. | Request fewer rows or read chunk forms individually with GET CHUNK. |
| INVALID_ARGUMENT `reason=no_index`, `reason=index_unavailable` or `reason=index_candidate_limit` | An opted-in GET BLOCKS filter covers more than 16 chunks and cannot use an index within its page bounds. | Add ALLOW SCAN, use a smaller selector or narrow an indexed comparison. |
| BUSY `reason=index_changed` or `reason=index_resource` | An indexed page overlapped a write or file resources were temporarily exhausted. | Retry the same page. |
| OUT_OF_RANGE reason=area_entry_too_large | One chunk cannot fit the response limit. | Read it with GET CHUNK or fewer COLUMNS; continue AFTER it. |
| RESYNC_REQUIRED reason=history_lost | SINCE is below the retained-deletion floor. | Rebuild the consumer's state and resume at an admitted position. |
| DISK_FULL reason=disk_full | The filesystem ran out of space during the request, including a WAL write or close during eviction that could be rolled back. | Free space before retrying. |
| INTERNAL | A conditional write is rejected if a boundary sync or WAL repair fails. | If SHOW STATUS reports a fence, run RECOVER TABLE or restart the writer before retrying. |

## Notes

SET CHUNK with a full form replaces both column domains, including text and bytes.
A projected write replaces presence and selected block columns while preserving metadata.
Continuing blocks retain unnamed values; newly present blocks initialize them from defaults, NULL, or zero.
Absent positions lose all block values.
The form's schema must match the table, and its projected flag and descriptors must match the requested columns.

Deleting every block leaves a written empty chunk with a version.
Collection preserves its producing version and time in a durable tombstone.
An active transaction keeps its earlier snapshot within the [Transactions](../TRANSACTIONS.md#limits) bounds.
Reading an unwritten chunk leaves it unwritten.

Plain area reads and scan pages do not share a snapshot.
Use [Transactions](../TRANSACTIONS.md) when you need a consistent view of one table.
Reads on a fenced table can still load a cold chunk if the cache can make room. Eviction leaves dirty batches and unresolved WALs in memory until orderly close or recovery.

## Edit several blocks in one chunk

```text
SET CHUNK 0 0 IN world BLOCKS (SET 0 0 kind = 3), (SET 1 0 kind = 5), (DELETE 0 1)
```

Each edit uses global block coordinates and must name a distinct block in the specified chunk.
SET assigns literal or parameter values to named block columns. It retains other values of existing blocks and initializes new blocks by the usual [SET BLOCK rules](BLOCKS.md#notes).
DELETE clears the block and its values.
The edits use the same block checks and variable-byte limits as individual edits, in list order.
Other blocks and chunk columns stay as they were. Initialize REQUIRED chunk columns before the first BLOCKS write.

The statement requires WRITE and accepts 1 to 1024 edits under the request-line limit.
If a condition or validation fails, the whole edit list is refused.
A successful write outside a transaction returns one chunk version and a changing batch makes one commit.
An unconditional batch uses the table's ordinary durability mode. With IF it follows the conditional chunk-write path.
Outside a transaction, an unchanged batch retains the existing version unless it publishes a message. A first accepted batch establishes a version, including one that only deletes absent blocks.
In a read-write transaction the reply is NULL and the batch stages a chunk-level write for COMMIT.
Both IF clauses are available outside transactions.
For the WAL and sync guarantees, see [What success means](../DURABILITY_CONTRACT.md#what-success-means).

## Table stats

SHOW TABLE STATS needs READ on the table, or MONITOR.

| Field | What it measures and when it changes |
| --- | --- |
| `chunks`, `present_blocks`, `tombstones` | The coordinate index's counts of populated chunks listed by SCAN CHUNKS, occupied block positions and currently retained deletions. `present_blocks` includes positions with zero or NULL values. Chunk metadata and tombstones contribute zero blocks. A writer reads the counts in constant time. A read-only server refreshes the index from committed storage as it does for scans. Each transaction publishes its changes to `chunks` and `present_blocks` together. |
| `loaded_chunks`, `cache_bytes` | The count of cached chunks and the table's share of the cache budget estimate. The estimate includes chunk objects, payload, presence, variable values and offsets, chunk columns, WAL batch and write scratch allocations. Each referencing chunk is charged for shared chunk-column state. The charge is refreshed at cache load, read-only refresh and checkpoint, and released when the cached instance is freed. Between those events it can lag changes to the buffers. |
| `slots`, `watches`, `feed_bytes` | Durable slots including lost slots, open watches including slot watches, and the table's current live feed memory charge. |
| `history_bytes`, `open_transactions` | The current charge for retained chunk states, including bookkeeping, and the number of snapshots still registered for this table. A transaction can hold a snapshot of the table before accessing it. |
| `files`, `disk_bytes` | Regular files under the table's directory and the sum of their lengths, including the local feed archive, metadata and auxiliary files. |
| `image_bytes`, `wal_bytes` | Lengths of live checkpoint images and live WALs at canonical coordinate paths. |
| `index_bytes` | Lengths of the coordinate inventory, shard logs and per-chunk count files, plus regular files in secondary index directories owned by the table, including replacement directories. |
| `archive_bytes` | Lengths of regular files in the table's local feed archive (`.chunkdb.feed/`), including retained WALs, pinned base images and base descriptors. Included in `disk_bytes`. |
| `wal_archive_bytes` | The archiver's last completed count. With `--archive-dir`, it counts sealed WAL lengths in the table epoch's directory at the destination. With `--archive-command`, it counts sealed WAL lengths staged locally for shipment. Null when disabled or unavailable. |
| `wal_archive_state` | `disabled` when continuous archiving is off, `available` after a successful observation including an empty archive, or `unavailable` before a complete observation or after its file usage could not be measured. A directory-mode archive whose previously observed directory disappears becomes unavailable on the next observation. |

Outside a read-only index refresh, the in-memory counts take constant time to sample. The statement releases its table lease before listing local regular files and reading their lengths. Work grows with the number of entries under the table directory. Cancellation and statement timeouts stop the listing between entries. The archiver checks destination availability and advances each changed directory's sample in batches of up to 256 entries between passes. It publishes the total after a complete observation of the directory. A running sample can leave the previous total visible until the directory is stable long enough to finish.
Concurrent file changes can affect what is counted. A missing or replaced table returns NO_TABLE. An unreadable table manifest returns INTERNAL and removes the local file gauges at the next sample. An unsigned 64-bit overflow in the local totals returns OUT_OF_RANGE. An unavailable continuous archive leaves the other fields available.

## Downsampled areas

`SCALE k USING reduction` returns each populated chunk as a downsampled form: every group of k blocks on each active axis becomes one sample.
k must be positive and divide every chunk side, so a group never crosses a chunk edge; a chunk of 16 x 16 blocks with `SCALE 4` has 4 x 4 samples.
Each chunk is reduced on its own, so the area can hold any number of chunks.
A sample is present when a block of its group is present; samples are numbered like blocks, with each side divided by k.
Each projected column, or every block column without COLUMNS, takes the value of one present block of the group:

| Reduction | Value | Column types |
| --- | --- | --- |
| MAX | The largest value. | Integers, bool, f32, f64 |
| MIN | The smallest value. | Integers, bool, f32, f64 |
| MODE | The most frequent value; of equally frequent values, the one that occurs first. | Integers, bool, bits |
| FIRST | The value of the first present block, NULL included. | All |
| ANY | The value of some present block that is not NULL; which block is unspecified. | All |

First means first in ascending local block index `x + width * (y + height * z)`, so x changes fastest.
MAX, MIN, MODE and ANY skip NULL values; their sample is NULL only when every present block of the group is NULL.
MAX and MIN skip NaN values and return NaN only when every value that is not NULL is NaN; -0 and 0 are equal, and of equal values the first wins.
A column of another type is refused with INVALID_ARGUMENT before any chunk is read.
The form keeps the chunk version, commit time, schema version and complete chunk columns, and adds section 7 with k and the reduction; see [Protocol](../PROTOCOL.md#chunk-form).
SET CHUNK refuses a downsampled form.
SCALE works with COLUMNS, WITH SCHEMA, LIMIT, AFTER and transactions, and the response limit counts the downsampled forms.
LIMIT and `max_area_chunks` count chunk positions. AFTER is a chunk coordinate. BLOCKS and WHERE select blocks before reduction.

## Tombstones

GET CHUNK returns an empty form for a retained tombstone; ordinary areas and scans omit it.
SCAN SINCE selects the tombstone by its stored producing revision and returns its coordinates and the version used by IF VERSION.
A scan reports current identities rather than every intervening change; use WATCH for an ordered change stream.
COMPACT TOMBSTONES requires table ADMIN and is unavailable inside transactions or on read-only servers.
BEFORE n forgets eligible retained tombstones through `min(n - 1, completed_revision)`; zero changes nothing.
Forgetting a tombstone removes its version token and permanently raises the cumulative deletion floor.
Requests below that floor receive `RESYNC_REQUIRED` with `floor`, `epoch`, and a known current frontier.
Compaction does not discard a durable slot's independently retained history.
A failure during publication, including a checkpoint failure, fences the table before the server logs the cause. Use RECOVER TABLE or restart the writer to bring the table back into service.

## Filter a scan

WHERE keeps the present blocks for which the condition is true; a block where it is false or NULL is left out.
Without SINCE, a scan with WHERE or BLOCKS lists only chunks with a matching block, and WITH DATA returns a form of those blocks with complete chunk columns.
LIMIT counts every chunk the page visits, kept or not, so a page can hold fewer rows than LIMIT, or none.
A BLOCKS scan uses the index to read chunk data only for chunks that intersect its block box.
With BLOCKS, LIMIT also counts excluded candidates within the selection's chunk x range.
The `after` cursor can therefore lie outside the BLOCKS selection, including on an empty page.
Continue AFTER the returned `after` coordinate while `more` is true; it is null when `more` is false.

```cql docs-check session=main
SET BLOCK 3 1 IN chunk_demo kind = 4
SCAN CHUNKS FROM chunk_demo WHERE kind > 2 LIMIT 1
SCAN CHUNKS FROM chunk_demo AFTER 0 0 WHERE kind > 2
```

```output
3
chunks = []
more = true
after = [0, 0]
epoch = <epoch>
position = 3
retained_deletion_floor = 0
chunks:
  1) [1, 0, 3]
more = false
after = NULL
epoch = <epoch>
position = 3
retained_deletion_floor = 0
```

A scan with SINCE requires WITH DATA when it uses WHERE or BLOCKS.
A scan with AREA or AREA AROUND can use SINCE without WITH DATA when it omits WHERE.
With SINCE, a scan lists every identity in its selected region that changed after the revision, or every changed identity when the scan covers the whole table.
When WITH DATA is present, each row includes a form of the matching blocks or null when no block matches or the chunk was deleted.
A consumer that replaces each listed chunk with that form, or drops the chunk on null, holds exactly the matching blocks.

To follow a filtered scan, start WATCH AFTER the first page's `epoch` and `position` as in [Resume a consumer](../FEED_RESUME.md), keep the scan's area when specified, and apply the same condition to each change's blocks.
For a BLOCKS scan, apply the same block bounds to each change.
This converges when the condition reads only the block's own columns, EXISTS and positions.
A change to a chunk column carries no blocks, so a condition on `chunk.column` needs the chunk read again with GET CHUNK when that column changes; a condition with NOW() selects at the time of each statement.

## Limits

GET AREA and GET BLOCKS with TO default to at most 4096 requested chunk cells and 67108864 encoded response bytes.
Configure these positive bounds with `--max-area-chunks` and `--max-area-response-bytes`; HELLO reports their effective values.
Without LIMIT or AFTER, a larger selector or response is refused.
The chunk bound applies before WHERE filters the selection. Chunk-bound errors include the configured maximum.
LIMIT or AFTER returns a map with `chunks`, `more` and `after` instead of the plain chunk array.
WITH SCHEMA wraps that map as `[schema_version, page]`.
The page visits at most LIMIT requested cells, including empty cells, and returns only populated chunks.
An omitted LIMIT uses `max_area_chunks`. The parser accepts an unsigned 64-bit integer for LIMIT and returns `SYNTAX` for a malformed value such as `-1`.
A parsed LIMIT of zero or above `max_area_chunks` returns `INVALID_ARGUMENT` with the configured maximum.
When `more` is true, resume the same selector strictly AFTER the returned coordinate; when it is false, `after` is null.
AFTER must have the table's exact coordinate arity and lie inside the requested range or Euclidean ball.
An empty page can advance across an empty region, and the response-byte bound can end a page before its requested cell count.
A populated chunk that cannot fit an otherwise empty page ends the page before it, so the next page starts at that chunk.
As a page's first cell, or in a plain area, it is refused with `OUT_OF_RANGE reason=area_entry_too_large chunk=x,y[,z] required=n limit=n`.
`required` is the size of a reply holding only that chunk; read it with GET CHUNK or fewer COLUMNS, then continue AFTER its coordinate.
A server started with `--max-area-response-bytes` of at least `required` returns that chunk in GET AREA.
Independent pages can observe intervening writes; pages inside a transaction share its snapshot and private writes.
A SCAN CHUNKS AFTER may lie outside its AREA; the page starts at the first chunk of the area after it.
SCAN CHUNKS runs inside a [BEGIN READ ONLY](TRANSACTION_STATEMENTS.md) transaction without SINCE: its pages list the chunks populated at the snapshot and report the snapshot's revision as `position`.
On a server started with `--read-only`, SCAN CHUNKS can read chunks outside its AREA while building or refreshing the table's coordinate index.

An empty page still provides a continuation when requested cells remain:

```cql docs-check
CREATE TABLE page_demo (kind u8) CHUNK 2 x 2
GET AREA 0 0 TO 2 0 FROM page_demo LIMIT 2 WITH SCHEMA
GET AREA 0 0 TO 2 0 FROM page_demo AFTER 1 0 LIMIT 2 WITH SCHEMA
```

```output
OK
schema_version = 1
more = true
after = [1, 0]
(empty)
schema_version = 1
more = false
after = NULL
(empty)
```

SCAN CHUNKS returns at most 1024 identities per page. Its separate 67108864-byte budget can end a page early or refuse a row that cannot fit. `--max-area-response-bytes` does not change that scan budget.
Chunk values follow [Tables](TABLES.md#limits) and [Server flags](../SERVER_FLAGS.md).
