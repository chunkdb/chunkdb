# Errors

An error without a `reason` in this table carries its own code in lowercase as the reason, for example `reason=invalid_argument`. See [Errors in the protocol](../../protocol/errors.md).

| Error | When | What to do |
| --- | --- | --- |
| BUSY `reason=index_changed` or `reason=index_resource` | An indexed page overlapped a write or file resources were temporarily exhausted. | Retry the same page. |
| BUSY reason=large_chunk_cache_full | A chunk needs a new cache container and none is free. Nothing changed. | See [Cache and memory](../../server/cache-and-memory.md). |
| CANCELLED or TIMEOUT, with `applied=false` | CANCEL or the statement timeout stopped the statement. | Retry, or read less at once. See [Deadlines](../../protocol/deadlines.md). |
| CHECK_FAILED check=name | A write would leave a block for which a [check](../tables/checks.md#checks) is false. Nothing changed. | Change the values. |
| CONFLICT | Your transaction loses its snapshot. | Follow [Retry a transaction](../../TRANSACTION_RETRY.md). |
| CONFLICT `reason=table_changed` | A table of a COPY was dropped, renamed or replaced while the statement started. Nothing changed. | Check the tables and send it again. |
| DISK_FULL reason=disk_full | The filesystem ran out of space during the request, including a WAL write or close during eviction that could be rolled back. | Free space before retrying. |
| DISK_FULL `reason=min_free_disk` or `reason=max_disk_bytes` | Free space is below the server's floor, or the table reached its size limit. Nothing changed. | See [Disk-full replies](../../protocol/disk-full.md). |
| INTERNAL | The table is fenced, a conditional write could not make the chunk's earlier writes durable, or its own sync failed and its frame was removed. | If SHOW STATUS reports a fence, run RECOVER TABLE or restart the writer before retrying. |
| INVALID_ARGUMENT | The geometry, values, or arguments are invalid. | Check the table and syntax. |
| INVALID_ARGUMENT | The corners of an AREA or BLOCKS selection are reversed. | Give the lower corner first on every axis. |
| INVALID_ARGUMENT | An area exceeds the requested-chunk limit, or the page LIMIT or AFTER is invalid for the selector. | Check the page arguments or use smaller areas. |
| INVALID_ARGUMENT `reason=incompatible_columns` | The source table of COPY has a column that the target lacks or has with another type, or the target has a REQUIRED column that the source lacks. | See [Columns](copy-area.md#columns). |
| INVALID_ARGUMENT | An area write, COPY, MOVE or SET CHUNKS exceeds `txn_max_written_chunks` or a transaction memory limit. | Write fewer chunks per statement. |
| INVALID_ARGUMENT | SCALE does not divide every chunk side, or a column type does not accept the reduction. | Choose another factor, reduction or COLUMNS. |
| INVALID_ARGUMENT | WHERE names an unknown column, mixes types, uses a parameter with no column to infer its type from or a short fixed-width parameter, or divides an integer by zero. | Check DESCRIBE and the condition. |
| INVALID_ARGUMENT | You run a write or COMPACT TOMBSTONES on a server started with `--read-only`. | Run it on a server started without `--read-only`. |
| INVALID_ARGUMENT `reason=no_index`, `reason=index_unavailable` or `reason=index_candidate_limit` | An opted-in GET BLOCKS filter covers more than 16 chunks and cannot use an index within its page bounds. | Add ALLOW SCAN, use a smaller selector or narrow an indexed comparison. |
| INVALID_ARGUMENT reason=feature_disabled | PUBLISH or TAG needs a feature the table does not have. `feature` names it. | Run [ENABLE FEATURE](../tables/feature-activation.md#feature-activation). |
| INVALID_ARGUMENT reason=follower | The table is a follower. | Write on the primary. |
| INVALID_ARGUMENT reason=id_reused | The ID names an earlier commit with another request. Nothing changed. | See [Request IDs](../../protocol/request-ids.md). |
| NO_TABLE | The table is absent or inaccessible. | Create it or request access. |
| OUT_OF_RANGE | The encoded area reply or scan reply exceeds its limit, or the first scan candidate exceeds the scan's data budget. | Read a smaller area, scan with a narrower result, or read chunk forms individually with GET CHUNK. |
| OUT_OF_RANGE | A block of COPY or MOVE lies outside the 64-bit coordinates. | Choose another position. |
| OUT_OF_RANGE | A computed value does not fit its column, or integer arithmetic overflows. | Change the expression or add a condition. |
| OUT_OF_RANGE reason=area_entry_too_large | One chunk cannot fit the response limit. | Read it with GET CHUNK or fewer COLUMNS; continue AFTER it. |
| OUT_OF_RANGE reason=returning_limit | The rows or encoded reply would exceed a RETURNING limit. `bound` and `limit` name it. Nothing changed. | Narrow the selection or projection. |
| OUTCOME_UNKNOWN stage=transaction_commit_sync | An area write, COPY, MOVE or SET CHUNKS made its decision visible and could not confirm its durability. | Run RECOVER TABLE or restart the writer, then check whether the statement applied before retrying. |
| OUTCOME_UNKNOWN stage=wal_append_repair | The write's WAL append failed and its bytes could not be removed. | Run RECOVER TABLE or restart the writer, then read the chunk before retrying. |
| PERMISSION_DENIED | You lack the right named by `right`. | Request access. |
| PROTOCOL reason=parameter_frame_limit | A parameter frame exceeds the size of its column or chunk form and the connection closes. | Reconnect and use the [parameter encoding](../../protocol/parameters.md). |
| RESYNC_REQUIRED reason=history_lost | SINCE is below the retained-deletion floor. | Rebuild the consumer's state and resume at an admitted position. |
| SCHEMA_MISMATCH | Your chunk form uses another schema version. The reply includes `current`, `actual` and `table`. | Read DESCRIBE and encode again. |
| SYNTAX | SCAN CHUNKS uses COLUMNS, or SINCE with WHERE or BLOCKS, and omits WITH DATA, or has a condition that does not parse. | Add WITH DATA and check the [condition rules](../../cql/conditions.md#conditions). |
| VERSION_MISMATCH | The destination version differs, or IF ABSENT found it populated. The reply includes `current`. [SET CHUNKS](../../protocol/area-writes.md) also gives `chunk` and `reason=if_version` or `reason=if_absent`. | Read that chunk again and recompute the batch. |

[Chunk and area reference index](../CHUNKS.md)
