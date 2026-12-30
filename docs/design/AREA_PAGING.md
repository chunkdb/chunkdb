# Configured limits and area pages

The server enforces these limits and serves these pages. [Area paging](../protocol/area-paging.md) gives the reply shape.

The directory configuration owns `--max-area-chunks`, `--max-area-response-bytes`, `--txn-max-written-chunks` and `--txn-max-read-chunks`.
Their positive defaults are 4096 requested cells, 64 MiB, 1024 written chunks and 8192 read chunks.
The same immutable values reach direct store admission, transaction bookkeeping and the corresponding HELLO limits.
Current request admission uses these values; checked historical records remain bounded by their admitted extent and structural validation rather than current request limits.

GET AREA without LIMIT or AFTER returns an array and rejects a selector exceeding its configured requested-cell or encoded-response bound.
LIMIT or AFTER selects a page map containing `chunks`, `more` and `after`.
Each entry holds the coordinates and the form, with complete chunk metadata under projection.
The page limit defaults to `max_area_chunks` and an explicit limit must be positive and no greater than that bound.
AFTER has exactly the table's two or three axes; zero in the third axis remains explicitly three-dimensional.
It names a position in coordinate order and may lie outside the selector, so that one cursor can continue the parts of a divided area.
Enumeration follows ascending x, y and z chunk coordinates and resumes at the first cell strictly after that position.
Range and Euclidean-ball selectors use checked coordinates and clipping at signed endpoints without enumerating an unbounded bounding box.
WITHIN intersects a ball with a box. Every plane between the bounds of the result holds a cell, so the next cell, the bounds and an empty result follow from the distances alone, also at the ends of the coordinates.
A clipped ball counts only its own cells toward the limits.

Each page bounds visited requested cells, including empty cells, separately from returned populated chunks.
When more cells remain, `after` names the last completely admitted visited cell; a completed page sets it to null.
An empty page can advance across empty cells, while an unfinished page must advance its cursor.
Encoded reply accounting includes the map, array, cursor, coordinates and complete checked forms before appending them.
A pending candidate that fits a page by itself but not the current page remains after the returned cursor and is reconsidered by the next independent request.
A candidate that cannot fit an otherwise empty page ends a page that already admitted a cell, so the next request starts at it.
As the first visited cell it produces `OUT_OF_RANGE reason=area_entry_too_large` with its coordinate, the size of a reply holding only it and the limit, without returning a partial reply or advancing past it.
The client then reads that chunk with GET CHUNK or a projection and resumes after it, so no page repeats without progress.
Retained chunk state, metadata, variable values and encoded output have explicit owners; incremental admission does not first accumulate an unbudgeted collection of forms.

Independent pages do not imply one snapshot or an unchanged table between requests.
Within a transaction each page uses the original snapshot and private overlays, and successful statement publication adds its complete observed coordinate set atomically to the configured read bound.
Byte or count refusal leaves private transaction data and bookkeeping unchanged.
