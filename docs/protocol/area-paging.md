# Area paging and downsampling

The `area_paging` feature permits GET AREA LIMIT and AFTER and its `chunks`, `more`, `after` page map.
The `area_scale` feature permits GET AREA SCALE and its downsampled forms.

A chunk too large for an empty page ends the page before it and is then refused with `OUT_OF_RANGE reason=area_entry_too_large chunk=... required=... limit=...`; see [chunks](../reference/chunks/paging-limits.md#limits).
The configured positive area bounds appear as both `max_area_chunks`/`max_response_bytes` and `limits.max_area_chunks`/`limits.max_area_response_bytes`.

GET AREA and GET BLOCKS with TO require LIMIT to be an unsigned 64-bit integer. A malformed value, including a negative integer, returns SYNTAX.
An unpaged selector that exceeds `limits.max_area_chunks` or a parsed LIMIT outside `1` through that maximum returns INVALID_ARGUMENT with the configured maximum in the message.
