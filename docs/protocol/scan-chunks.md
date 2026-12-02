# SCAN CHUNKS and block selection

The `scan_area` feature permits SCAN CHUNKS with AREA or AREA AROUND.
The `watch_area_replace` feature permits WATCH AREA on a streaming ordinary table watch without SLOT.
The `block_selection` feature permits the BLOCKS selection in GET, AGGREGATE and SCAN CHUNKS and WHERE in GET AREA and GET BLOCKS with TO.

SCAN CHUNKS returns a map with `chunks`, `more`, `epoch`, nullable completed `position`, and `retained_deletion_floor`.
With WHERE or BLOCKS, the map adds `after` after `more` with the last chunk coordinate counted toward the page limit, or null when `more` is false.
With BLOCKS this cursor can lie outside the selected region because the limit also counts excluded candidates within its chunk x range.
Its rows are `[coordinates..., chunk_version]`, with a form-or-null appended under WITH DATA.
Rows ascend by cx, then cy, then cz.
SINCE compares stored producing revisions, includes retained deletions and refuses a revision below the deletion floor with `RESYNC_REQUIRED reason=history_lost floor=... epoch=...`, adding `current` when known.
A SCAN CHUNKS with SINCE requires WITH DATA when it uses WHERE or BLOCKS.
LIMIT defaults to 1024 and accepts 1 through 1024. The scan uses a fixed 67108864-byte data budget. It can end a page early, or return OUT_OF_RANGE when the first candidate alone exceeds that budget. The server returns INVALID_ARGUMENT if the encoded rows exceed the scan response limit.
