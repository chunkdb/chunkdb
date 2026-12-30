# Area paging and downsampling

The `area_paging` feature permits LIMIT and AFTER on GET AREA and GET BLOCKS with TO. Their page map has `chunks`, `more`, and `after`.
The `area_scale` feature permits SCALE and its downsampled forms on both statements.
The `area_within` feature permits [WITHIN](../reference/chunks/chunk-statements.md#arguments) after AREA AROUND in every statement that takes one. It also permits an AFTER outside the area on GET AREA and GET BLOCKS with TO, which a server without it refuses with INVALID_ARGUMENT.

A chunk too large for an empty page ends the page before it and is then refused with `OUT_OF_RANGE reason=area_entry_too_large chunk=... required=... limit=...`; see [chunks](../reference/chunks/paging-limits.md#limits).
The configured positive area bounds appear as both `max_area_chunks`/`max_response_bytes` and `limits.max_area_chunks`/`limits.max_area_response_bytes`.

When supplied, LIMIT on GET AREA or GET BLOCKS with TO takes an unsigned 64-bit integer. A malformed value, including a negative integer, returns SYNTAX.
An unpaged selector that exceeds `limits.max_area_chunks` or a parsed LIMIT outside `1` through that maximum returns INVALID_ARGUMENT with the configured maximum in the message.
