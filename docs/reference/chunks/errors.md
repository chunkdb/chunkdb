# Errors

| Error | When | What to do |
| --- | --- | --- |
| DISK_FULL reason=disk_full | The filesystem ran out of space during the request, including a WAL write or close during eviction that could be rolled back. | Free space before retrying. |
| INTERNAL | A conditional write is rejected if a sync or WAL repair for the chunk's earlier writes fails, or if its own sync fails and its frame is removed. | If SHOW STATUS reports a fence, run RECOVER TABLE or restart the writer before retrying. |
| INVALID_ARGUMENT | An unpaged area exceeds the requested-cell limit, or the page LIMIT or AFTER is invalid for the selector. | Check the page arguments or read smaller areas. |
| INVALID_ARGUMENT | Encoded scan rows exceed the scan reply byte limit. | Request fewer rows or read chunk forms individually with GET CHUNK. |
| INVALID_ARGUMENT | SCALE does not divide every chunk side, or a column type does not accept the reduction. | Choose another factor, reduction or COLUMNS. |
| INVALID_ARGUMENT | The geometry, values, or arguments are invalid. | Check the table and syntax. |
| INVALID_ARGUMENT | WHERE names an unknown column, mixes types, uses a parameter with no column to infer its type from or a short fixed-width parameter, or divides an integer by zero. | Check DESCRIBE and the condition. |
| INVALID_ARGUMENT reason=id_reused | The ID names an earlier commit with another request. Nothing changed. | See [Request IDs](../../protocol/request-ids.md). |
| INVALID_ARGUMENT | You run a write on a server started with `--read-only`. | Run it on a server started without `--read-only`. |
| NO_TABLE | The table is absent or inaccessible. | Create it or request access. |
| OUTCOME_UNKNOWN stage=transaction_commit_sync | An area write or SET CHUNKS made its decision visible and could not confirm its durability. | Run RECOVER TABLE or restart the writer, then check whether the statement applied before retrying. |
| OUT_OF_RANGE | The encoded area reply exceeds its limit, or the first scan candidate exceeds the scan's data budget. | Read a smaller area or scan with a narrower result. |
| OUT_OF_RANGE reason=area_entry_too_large | One chunk cannot fit the response limit. | Read it with GET CHUNK or fewer COLUMNS; continue AFTER it. |
| OUTCOME_UNKNOWN stage=wal_append_repair | The write's WAL append failed and its bytes could not be removed. | Run RECOVER TABLE or restart the writer, then read the chunk before retrying. |
| PERMISSION_DENIED | You lack READ or WRITE. | Request access. |
| RESYNC_REQUIRED reason=history_lost | SINCE is below the retained-deletion floor. | Rebuild the consumer's state and resume at an admitted position. |
| SCHEMA_MISMATCH | Your chunk uses another schema version. | Read DESCRIBE and encode again. |
| PROTOCOL reason=parameter_frame_limit | A WHERE frame exceeds its column's parameter size and the connection closes. | Reconnect and use the [parameter encoding](../../protocol/parameters.md). |
| SYNTAX | SCAN CHUNKS uses SINCE with WHERE or BLOCKS and omits WITH DATA, or has a condition that does not parse. | Add WITH DATA and check the [condition rules](../../cql/conditions.md#conditions). |
| VERSION_MISMATCH | The destination version differs, or IF ABSENT found it populated. The reply includes `current`. [SET CHUNKS](../../protocol/area-writes.md) also gives `chunk` and `reason=if_version` or `reason=if_absent`. | Read that chunk again and recompute the batch. |
| OUT_OF_RANGE reason=returning_limit | The rows or encoded reply would exceed a RETURNING limit. The group made no changes. | Narrow the selection or projection. |
| INVALID_ARGUMENT `reason=no_index`, `reason=index_unavailable` or `reason=index_candidate_limit` | An opted-in GET BLOCKS filter covers more than 16 chunks and cannot use an index within its page bounds. | Add ALLOW SCAN, use a smaller selector or narrow an indexed comparison. |
| BUSY `reason=index_changed` or `reason=index_resource` | An indexed page overlapped a write or file resources were temporarily exhausted. | Retry the same page. |

[Chunk and area reference index](../CHUNKS.md)
