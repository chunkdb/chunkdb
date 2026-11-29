# Protocol in chunkdb

A connection sends one CQL statement per line. Ordinary replies arrive in request order even when requests are pipelined.
One TCP read or TLS read can contain several replies or part of a reply. Parse each reply using its protocol framing.
WATCH changes the connection into a push stream, where a successful ACK has no reply.
BACKUP STREAM is a single reply with a sequence of bounded bulk frames.
[CQL](CQL.md) defines statements; [users](USERS.md) defines rights.

## Transport and greeting

TCP uses `chunk://`; TLS uses `chunks://` with certificate validation in the client.
Lines end with LF or CRLF; a line cut off at end of stream is never executed.
The terminator counts toward `--max-line-bytes` (65536 by default). An overlong request line receives `PROTOCOL reason=request_line_limit` and closes the connection.
Before authentication, request lines and parameter header lines take at most 8192 bytes or `--max-line-bytes`, whichever is smaller. The same bound applies to the `client_name` payload. An overlong `client_name` payload receives `INVALID_ARGUMENT reason=option_value` when the server can drain it.
Binary parameter frames do not count toward that line limit.
A PROXY protocol v2 header and the TLS handshake each have their own `--client-io-timeout-ms`, in that order, before the HELLO deadline starts.
Until authentication succeeds, HELLO, AUTH and all their parameter frames must arrive within `--client-io-timeout-ms` of that start. An unfinished greeting receives `PROTOCOL reason=hello_timeout` before the connection closes if the server can send a reply.
After authentication, each request line must arrive within `--client-io-timeout-ms` of its first byte, each frame header within it of the end of the line or of the previous frame, and each frame body, kept or drained, within it of the end of its header. A stalled line closes the connection. A frame that misses its deadline receives `PROTOCOL reason=parameter_timeout` before the connection closes.
The server checks the frame deadline before decoding buffered or newly readable bytes that could finish the frame.
Waiting for the server's input credit does not count: a request's frame deadline starts again when the credit is granted, and a wait longer than `--client-io-timeout-ms` receives `BUSY reason=input_budget` and the connection closes.
Before authentication a request does not wait for input credit: each kept frame is charged the length its header gives when the header arrives, and a frame the server's login input credit cannot hold receives `BUSY reason=input_budget` and the connection closes.

The first line must be HELLO 3. The closing reasons for an unsupported version, an early statement or AUTH without a pending SCRAM exchange are listed under [Connection-closing replies](#connection-closing-replies).
`HELLO 3` alone is accepted only under `--auth none`; otherwise it receives AUTH_REQUIRED.
An authenticated exchange uses these grammar forms:

```text
HELLO 3 USER <name> $1    # client-first SCRAM message in parameter 1
AUTH $1                 # client-final SCRAM message in parameter 1
```

Spaces and horizontal tabs can separate the tokens in HELLO and AUTH. The user name and its following parameter require a separator.
Terminal framing errors and handshake timeouts after a recognized login line are queued when [login auditing](SERVER_FLAGS.md#logs) is enabled.
The first reply is `+SCRAM <server-first>`; AUTH success is the HELLO map below.
SCRAM-SHA-256 uses a GS2 header, nonce/salt/iteration fields and a client proof; messages are at most 1024 bytes.
The client-first message starts with `n,,` for a login that is not bound, or with `p=tls-exporter,,` or `p=tls-server-end-point,,` for a login bound to its TLS connection (SCRAM-SHA-256-PLUS).
The client-final message of a bound login carries `c=` with the base64 of that header followed by the channel binding data: the 32-byte TLS exporter of RFC 9266 for `tls-exporter`, the server certificate hash of RFC 5929 for `tls-server-end-point`.
`tls-exporter` needs TLS 1.3; `tls-server-end-point` works on TLS 1.2 and 1.3 unless the signature algorithm of the server certificate defines no single hash, as Ed25519 does not.
A binding the connection cannot give receives INVALID_ARGUMENT: any type on a connection whose TLS does not end at the server, `tls-exporter` below TLS 1.3, or an unknown type; `y,,` receives it on a TLS connection.
Binding data that differs from what the server sees receives `AUTH_FAILED reason=channel_binding`: something between the client and the server ends TLS.
With `--auth-channel-binding require` a login that is not bound receives `AUTH_REQUIRED reason=channel_binding`; an unbound login of a user that requires binding fails like a wrong password.
The client verifies the server-final signature before accepting the session.
Wrong passwords and unknown names receive AUTH_FAILED with the same message.
The default limit is five failed HELLO or AUTH attempts per connection. The attempt that reaches `--auth-max-failures-per-connection` keeps its error code and message and closes with `reason=auth_failure_limit`. Use `login_reason` for the underlying diagnosis. A binding mismatch on that attempt sends `AUTH_FAILED reason=auth_failure_limit login_reason=channel_binding`.
A source address is an IPv4 address or an IPv6 /64.
By default, 5 failed credential or channel-binding proofs from one source address ban that address for 1 second. Configure these with `--auth-ban-failures` and `--auth-ban-ms`.
When a ban ends, the address's failures are reset, so it again has 5 failures before the next ban.
A banned address receives `RATE_LIMITED reason=auth_ban retry_after_ms=...` and its connection closes; the reply that starts a ban and replies during a ban are delayed by 50 ms.
A successful login from the address clears only the failures of its own user name; failures for other names, existing or not, stay counted.
An address tracks failures separately for at most 8 names at a time; failures for further names are cleared by no login.

A second HELLO receives PROTOCOL. A complete second HELLO leaves an authenticated connection open.

| HELLO map key | Value |
|---|---|
| `protocol` | Integer 3. |
| `server_version` | Bulk version string. |
| `max_line_bytes` | Configured request-line limit. |
| `max_parameters` | 65535. |
| `max_area_chunks` | Configured requested cells per area or page; default 4096. |
| `max_response_bytes` | Configured complete area or point-list response bytes; default 67108864. |
| `max_scan_limit` | 1024. |
| `server_signature` | Bulk SCRAM `v=<signature>`, or null without authentication. |
| `connection_id` | Nonzero unsigned process-local connection identifier. |
| `features` | Array of supported protocol capability names. |
| `options` | Map of applied options and effective values. |
| `not_applied` | Map of requested option names to maps containing `reason`. |
| `idle_timeout_ms` | Configured idle timeout in milliseconds. |
| `limits` | Map of area, transaction, watch, returning, expression and message ceilings. |
| `replication` | Map holding the local `role` and Boolean `read_only`. |

An authenticated connection waiting for its next request closes at `idle_timeout_ms`. An open transaction can expire separately under its own duration limit.

Append `WITH client_name='name',statement_timeout_ms=0` to HELLO to request session options.
Keys are case-insensitive. Duplicates and invalid known values receive INVALID_ARGUMENT with `option` and `reason=duplicate_option` or `reason=option_value`, respectively, without counting as authentication failures.
`client_name` accepts quoted UTF-8 text or a UTF-8 parameter. An empty name is valid.
`statement_timeout_ms` accepts an unsigned integer from zero through 86400000, including an eight-byte little-endian parameter.
Unknown keys are accepted and reported with `reason=unknown_option`.
Before authentication HELLO takes at most 12 parameters; a HELLO with more receives PROTOCOL and closes without its frames being read.

When the data directory has `write_tags` enabled, the applied `default_tag` appears in `options` as bulk bytes, including a zero-length value when explicitly supplied.
Before activation, HELLO reports a requested `default_tag` in `not_applied` with `reason=feature_disabled`. Reconnect after activation to apply it.
HELLO takes it as a text literal, hex byte literal, or binary parameter of at most 256 bytes. NULL is invalid.
Use `block_value_lookup=true` to opt into index-or-ALLOW-SCAN admission for larger rectangular GET BLOCKS filters on this connection. It takes a Boolean literal or a one-byte Boolean frame. When supplied, its applied Boolean value appears in `options`. Omitting it or sending false keeps the existing rectangular scan behavior.

The effective statement timeout appears in `options`, including the server default when HELLO omits it.
Options become visible only after authentication succeeds.

The HELLO reply advertises the following capabilities.

- `area_paging`
- `area_scale`
- `block_selection`
- `channel_binding`
- `connection_controls`
- `feed_progress`
- `lineage`
- `messages`
- `ordered_versions`
- `protocol_foundation`
- `read_metadata`
- `read_only_transactions`
- `replication_apply`
- `replication_watch`
- `returning`
- `scan_area`
- `slot_areas`
- `slot_filters`
- `slot_partitions`
- `slot_takeover`
- `statement_timeout`
- `watch_area_replace`
- `watch_catalog`
- `watch_channel`
- `slot_members`
- `block_batches`
- `secondary_indexes`
- `block_value_lookup`
- `failover`
- `write_tags`

The `returning` feature permits [RETURNING](#returning) on SET BLOCK and DELETE BLOCK; `limits.max_returning_rows` bounds its rows and `limits.max_expression_nodes` each expression.
The `area_paging` feature permits GET AREA LIMIT and AFTER and its `chunks`, `more`, `after` page map.
The `area_scale` feature permits GET AREA SCALE and its downsampled forms.
The `read_only_transactions` feature permits BEGIN READ ONLY and SCAN CHUNKS inside it.
The on-disk `commit_groups` bit records a storage owner in the INACTIVE state. The existing [transaction commands](reference/TRANSACTION_STATEMENTS.md) can read several tables and write one table per transaction.
The `watch_catalog` feature permits WATCH CATALOG and its `catalog` events.
The `slot_areas` feature permits several areas in CREATE SLOT and adds `areas` to the SHOW SLOTS filters.
The `scan_area` feature permits SCAN CHUNKS with AREA or AREA AROUND.
The `watch_area_replace` feature permits WATCH AREA on a streaming ordinary table watch without SLOT.
The `block_selection` feature permits the BLOCKS selection in GET, AGGREGATE and SCAN CHUNKS and WHERE in GET AREA and GET BLOCKS with TO.
The `replication_apply` feature permits follower tables and [APPLY](reference/FEED.md#apply).
The `messages` feature permits [PUBLISH](#messages) on writes and the `messages` element of change and chunks pushes; `limits.max_message_bytes` bounds a message.
The `slot_partitions` feature advertises CREATE SLOT PARTITIONS, WATCH SLOT PARTITION, and the SHOW SLOTS `partitions` array.
The `replication_watch` feature permits WATCH table REPLICATION and its single-table replication stream.
The `watch_channel` feature permits `CHANNEL` in WATCH and CREATE SLOT and adds `channels` to slot filter maps.
The `slot_members` feature advertises WATCH SLOT MEMBER, generation-qualified ACK, and the rebalance push.
The `block_batches` feature permits [GET BLOCKS with a point list](#block-batches) and [SET CHUNK BLOCKS](reference/CHUNKS.md#edit-several-blocks-in-one-chunk).
The `secondary_indexes` feature advertises [CREATE INDEX and DROP INDEX](reference/TABLES.md#secondary-indexes) for fixed-width block columns. The `block_value_lookup` feature advertises [block lookups by value](#block-lookups-by-value), ALLOW SCAN, and the corresponding HELLO option.
An administrator with ADMIN on `*` enables the directory feature before CREATE INDEX. When disabled, the reply is INVALID_ARGUMENT with `reason=feature_disabled` and `feature=secondary_indexes`.
RESTORE TABLE of an indexed backup requires a single-writer destination. An incompatible writer mode returns INVALID_ARGUMENT before publication.
Indexed mutations keep their normal write replies and durability modes. Large mutations can use temporary index files before the write decision.
The `failover` feature adds `PROMOTE TABLE`, the HELLO `replication` map, and `role` and `epoch` to the entries in SHOW STATUS `tables`.
The HELLO role is a bulk string. `primary` means only primary tables or an empty catalog, `follower` means only follower tables, and `mixed` means both. `unknown` means a table is out of service, including after feed cleanup fails, or the catalog requires migration or feature recovery. The `read_only` Boolean reports the server's access mode independently. HELLO reports local state at login. Check the target table's serving state before routing writes.
A chunk too large for an empty page ends the page before it and is then refused with `OUT_OF_RANGE reason=area_entry_too_large chunk=... required=... limit=...`; see [chunks](reference/CHUNKS.md#limits).
The configured positive area bounds appear as both `max_area_chunks`/`max_response_bytes` and `limits.max_area_chunks`/`limits.max_area_response_bytes`.
`limits.txn_max_written_chunks` and `limits.txn_max_read_chunks` are the configured transaction chunk-count bounds.
The `limits` map encodes `max_area_chunks`, `max_area_response_bytes`, `txn_max_written_chunks`, `txn_max_read_chunks`, `max_watches`, `max_returning_rows` (65536), `max_expression_nodes` (256), and `max_message_bytes` (16384), in that order.
The read bound counts distinct table and chunk-coordinate pairs and applies to ordinary BEGIN. READ ONLY keeps no chunk read set.

BEGIN opens a transaction on the connection. Its first executable statement, including PING or DESCRIBE, captures one directory cut for tables the session can read and records errors for authorized tables unavailable at that cut. The server charges snapshot bookkeeping to the transaction and server byte limits before registering snapshots.
An authorized statement that uses a table that was busy or advanced during capture receives `CONFLICT reason=snapshot_busy`.
Transactional GET AREA, GET BLOCKS and AGGREGATE check the table's snapshot even when the selection is empty or reads only staged writes. SCAN CHUNKS in a READ ONLY transaction checks its snapshot even for an empty page. If the snapshot was evicted for history space, the statement returns `CONFLICT reason=history_limit`.
COMMIT with writes returns the written table's revision, or null when it publishes nothing. A write to a second table returns `INVALID_ARGUMENT reason=invalid_argument` and leaves the earlier writes staged.
COMMIT with writes checks block and whole-chunk dependencies across the participating tables. A changed block value or presence, or a newer revision for a whole-chunk dependency, returns `CONFLICT reason=chunk_changed`.
Predecision cache-admission, chunk-lock and checkpoint waits can return `CONFLICT reason=duration` if the transaction deadline expires.
Earlier relaxed writes used as inputs have their own durability boundary. See the [durability contract](DURABILITY_CONTRACT.md).
An absent or changed snapshot table can return `CONFLICT reason=table_changed` on a table statement or COMMIT. See [Transaction statements](reference/TRANSACTION_STATEMENTS.md).

The statement timeout starts after the complete request is framed and includes queue wait.
`CANCELLED` and statement `TIMEOUT` carry `applied=false` and mean that the statement did not apply.
An operation admitted to its irreversible decision completes with its real result.
Transport timeouts remain independent and close the connection.
Large chunk, area and RETURNING replies retain their schema, projection and immutable state while bounded output continuations drain.
Output progress renews the reply deadline; a stalled writer closes the connection.
TLS replies are written in slices of up to 16 KiB, and each successful write renews the deadline while output remains.

## Session controls

`SHOW CONNECTIONS` returns an array of maps containing `id`, `user`, `peer`, `state`, `statement`, and `progress`.
An unauthenticated user or an idle statement is represented by NULL in its field.
The `state` values are `handshake`, `idle`, `queued`, `running`, `writing`, `watch`, and `closing`.
`progress` is NULL unless the active statement reports progress. RESTORE TABLE, BACKUP STREAM and CHECK TABLE report integers `files_done`, `files_total`, `bytes_done`, and `bytes_total`, in that order.
RESTORE TABLE reports files and bytes copied while the statement runs. BACKUP STREAM reports file contents sent to the transport, including while its state is `writing` and excluding headers, checksums and framing.
CHECK TABLE uses the file fields for chunk counts and reports zero for both byte fields.
CREATE INDEX reports `chunks_done` and `chunks_total` as unsigned integers, with all four file and byte counters set to zero. Progress clears when the statement completes.
The reply includes every authorized connection within a 1048576-byte response limit or fails with `OUT_OF_RANGE reason=response_limit` without a partial listing.
When the server's output reserve for listings is held by unread listings, it receives `BUSY reason=reply_budget`; logins and other replies do not draw from that reserve.
Users control sessions belonging to their current user incarnation; ADMIN on `*` may control every session, and MONITOR may list every session.

`CANCEL id` returns `{cancelled: bool}` and accepts cancellation only before the target statement enters its irreversible decision.
Missing, unauthorized, idle, decision-entered and self targets return false.
An accepted cancellation normally ends that statement with `CANCELLED applied=false` and leaves the connection available for its next request. During a started BACKUP STREAM reply it closes the connection.
`KILL CONNECTION id` returns `{killed: bool}` and closes the target after any decision-entered statement completes.
Missing or unauthorized targets return false.
If KILL wins before a queued or running statement enters its decision and its reply has yet to start, the server attempts a bounded `CANCELLED applied=false reason=connection_killed` reply on the target before closing.
An accepted self-KILL adds `reason: "self_kill"` to the reply map before closing.
KILL closes a pending read-only reply immediately and releases its retained state.
Once WATCH replies, its initiating statement has completed and CANCEL returns false. KILL closes the watch, releases its subscription and frees any manual slot claim. A killed member follows the group's disconnect timeout.

## Backup stream

BACKUP TO and BACKUP STREAM capture a common cut of the table data in a multi-table catalog. The directory reply and stream file still enumerate one epoch and revision per table.

Send `BACKUP STREAM\r\n` on an authenticated session (or after HELLO 3 with auth none) and wait for the complete reply before sending another request.
Admission and preparation failures use an ordinary error reply.
A success starts with `+BACKUP STREAM\r\n`. One or more nonempty bulk frames follow, each encoded as `$<decimal length>\r\n<payload>\r\n` with at most 65408 payload bytes.
The sequence ends with an empty bulk frame, `$0\r\n\r\n`. The nonempty payloads concatenate in order to form one [backup stream file](STORAGE_FORMAT.md#backup-stream-file).
The client must receive the terminator and validate the container before treating it as complete. Once it receives the terminator it may send the next request.

The statement timeout includes preparation and transfer up to admission of the terminal frame. CANCEL and statement timeout after the start line close the connection without a terminator. KILL, peer close and unexpected input can also stop the stream.
Each encoded buffer starts its output progress deadline when it is ready to send. Successful writes renew that deadline while bytes remain. A stalled buffer closes the connection even after the terminal frame is admitted.
Use a separate connection for SHOW CONNECTIONS, CANCEL and KILL.

## Manual promotion

`PROMOTE TABLE t` returns a map with bulk strings `table`, `epoch` and `parent_epoch`, and an unsigned `fork_revision`. Epochs are 32 lowercase hexadecimal digits. The server encodes the success reply before publishing the decision and returns it once the new epoch is durable and serving the table name.
`SET BLOCK`, `DELETE BLOCK` and `SET CHUNK` on a follower return `INVALID_ARGUMENT reason=follower` before disk admission. Promotion of an already writable table returns `INVALID_ARGUMENT reason=not_follower`. An unconfirmed publication or failure opening the durable successor returns `OUTCOME_UNKNOWN stage=table_promotion table=...`. Recover the table and inspect its role and epoch before retrying.
Clients should refresh version tokens when the epoch changes. Resume table watches using an epoch and revision together. Rediscovery after transport loss leaves the outcome of an unanswered mutation unresolved.

## WAL archive restore

To roll a backup forward with `chunkdb_restore --archive`, use an anchored server-directory backup from `BACKUP TO`. `--seal-ms` accepts format-3 and newer seals. `--until-revision` needs a format-4 or newer anchor. For `--until-time`, run `ENABLE FEATURE 'wal_archive_time'`, restart the archive writer, and take the backup after a format-5 seal. `SHOW STATUS` adds an integer `time_bound_ms` to each sealed table in `archive.tables`. A positive value certifies commit times strictly below that value. Zero means the seal certified only the table revision. See [Incremental backup and point-in-time restore by revision](BACKUP.md#incremental-backup-and-point-in-time-restore-by-revision) and [Restore an incremental backup by commit time](BACKUP.md#restore-an-incremental-backup-by-commit-time).
The archive samples catalog names, manifests, grants and the migrations ledger under a single metadata decision boundary. To restore a time cut that includes writes from a schema newer than the selected catalog seal, the tool needs a seal with the exact applied schema at or before the certifying seal.

## Parameters

A lexical scan counts `$n` tokens outside quoted literals and identifiers, independently of whether the statement parses.
That count determines the number of following frames.
Valid statements use unique indices from `$1` through `$n`; frames bind by numeric index even when references appear out of order.
Each frame is `$<byte length>\r\n<bytes>\r\n`; `$-1\r\n` means NULL.
The server also accepts LF for either request frame line ending.
These are data bytes and are never parsed as CQL text.
A parameter in a WHERE condition is encoded as the type of the column it is compared or combined with.

| Column / value | Parameter bytes |
|---|---|
| uN, iN | 8-byte little-endian integer, range checked against the column. |
| bool | One byte, 0 or 1. |
| f32, f64 | IEEE 754 little-endian, 4 or 8 bytes. |
| bits(N) | ceil(N/8) bytes, lowest bit first. |
| text, bytes | UTF-8 text or uninterpreted bytes, within the column bound. |
| SET CHUNK form | Chunk form defined by [Chunk form](#chunk-form). |
| Expression | The type of the column operand it meets ([Conditions](CQL.md#conditions)). |
| IF VERSION $n | 8-byte little-endian u64. |
| PUBLISH $n | The message bytes, at most `limits.max_message_bytes`. |
| TAG $n | The write tag as 0–256 binary bytes. |

The server bounds a frame before reading its body where the statement's schema permits it.
For SET BLOCK, DELETE BLOCK and the META and BLOCKS forms of SET CHUNK, the sum of actual declared frame lengths is bounded at 67,117,056 bytes, or 67,117,312 bytes with TAG. Add `limits.max_message_bytes` when PUBLISH also uses a parameter.
The TAG allowance applies even to an empty tag frame. Each header is checked before its payload is read or allocated. NULL frames add no payload bytes. SET CHUNK with a chunk-form parameter has its own form bound. Small values remain accepted when their columns allow larger maxima.
An oversized typed frame ordinarily closes the connection with `PROTOCOL reason=parameter_frame_limit`. Exceeding the combined parameter payload limit closes it with `INVALID_ARGUMENT reason=statement_parameter_limit`.
Invalid statements, missing tables and unknown parameter columns drain their frames under `--max-unparsed-parameter-bytes`, default 1048576 payload bytes.
Before HELLO, a non-handshake statement or wrong protocol version receives PROTOCOL and closes without waiting for advertised frames.
Recoverable HELLO syntax and option errors drain their frames before replying, so a later handshake remains correctly framed.
Repeated or gapped indices still determine the drain count by token occurrence; quoted `$n` text does not count.
After draining, SYNTAX, UNKNOWN_COMMAND or the semantic error leaves the connection usable.
Malformed framing or an excessive discard size receives PROTOCOL and closes; unread payload bytes never become statements.

A bounded fixed-width value of the wrong length returns INVALID_ARGUMENT and preserves the connection.

## Read metadata

DESCRIBE returns `table`, `version`, `columns`, `chunk`, `large`, `options`, `epoch`, `revision`, `dims`, and `chunk_columns`, followed by any of `checks`, `indexes`, and `fenced` in that order. Column maps contain `id`, `name`, `type`, `null`, `required`, and `default`, in that order.
An indexed table also returns `indexes`, an array of maps with bulk strings `name` and `column`, null `prefix`, and bulk string `state` equal to `ready`.
In WATCH CATALOG both index statements produce a table event with `action=alter` and the updated DESCRIBE map without `revision`.
When the server cannot confirm the table manifest replacement is durable, index DDL returns `OUTCOME_UNKNOWN stage=index_manifest`. The catalog revision remains unsettled and the table needs recovery.
A durable definition followed by a reopen failure returns INTERNAL with `reason=index_ddl_committed`. Indexed mutations return INTERNAL with `reason=index_recovery_required` after an index layer fails closed. In both cases RECOVER TABLE reopens the table.
`version` is the schema version; `revision` is the completed commit frontier within the 32-hex-digit table epoch.
Inside a transaction, DESCRIBE's snapshot `revision` is informational. COMMIT validates chunk observations from data statements.
Read-only mode encodes an unknown frontier as null; read-write mode returns an unsigned integer.
DESCRIBE of a fenced table adds `fenced` with its reason and encodes its frontier as null.
If tombstone compaction fences a table during publication, the reason is `tombstone compaction failed during publication`. The server makes the fence visible before logging the failure, including a checkpoint failure during compaction.
The frontier includes terminal reservation gaps but never crosses an unfinished producer.

SHOW TABLE STATS returns a map that includes `present_blocks` as an unsigned integer. It counts present block positions across the table, including present blocks with zero or NULL values. Each transaction publishes its changes to `chunks` and `present_blocks` together. See [Table stats](reference/CHUNKS.md#table-stats) for the other fields.

The table stats map has 22 entries. `epoch` and `wal_archive_state` are bulk strings. `revision` and `wal_archive_bytes` are unsigned integers or null. The other fields are unsigned integers. `archive_bytes` retains its local feed archive meaning. `wal_archive_bytes` comes from the archiver's last complete observation of continuous archive WALs at the directory destination or in local command staging. `wal_archive_state` is `disabled`, `available` or `unavailable`. Only `available` carries a numeric `wal_archive_bytes`, which is zero for an empty archive.

| GET clauses | Encoded value |
| --- | --- |
| BLOCK without metadata | Row array, or null. |
| BLOCK WITH VERSION | `[chunk_version, row_or_null]`. |
| BLOCK WITH SCHEMA | `[schema_version, row_or_null]`. |
| BLOCK with both | `[chunk_version, schema_version, row_or_null]`, regardless of clause order. |
| AREA or BLOCKS | An array of `[coordinates..., form]` rows. LIMIT or AFTER returns a map with `chunks`, `more`, `after`, in that order. |
| AREA or BLOCKS WITH SCHEMA | `[schema_version, result]`, with the same array or page map. |

Versions and rows share the chunk read or transaction snapshot boundary; schemas remain pinned by the table lease.
Transaction-private modified chunks have null versions until committed.
A block's absent row can have a version when its containing chunk retains a committed version.
Collection retains empty chunks' producing versions and times in checked tombstones.
Never-written chunks and identities forgotten by tombstone compaction have null versions.
For a written chunk in an ordinary table, GET BLOCK WITH VERSION, point-list GET BLOCKS WITH VERSION, GET CHUNK, GET AREA, rectangular GET BLOCKS and SCAN CHUNKS return its producing revision or the table's name floor, whichever is higher.
These statements return the primary's producing revision on a follower.
Schema versions remain known for absent rows and empty areas; area consistency otherwise remains unchanged.
Coordinate tuples contain exactly `dims` signed values: x and y, then z only in a three-dimensional table.

SCAN CHUNKS returns a map with `chunks`, `more`, `epoch`, nullable completed `position`, and `retained_deletion_floor`.
With WHERE or BLOCKS, the map adds `after` after `more` with the last chunk coordinate counted toward the page limit, or null when `more` is false.
With BLOCKS this cursor can lie outside the selected region because the limit also counts excluded candidates within its chunk x range.
Its rows are `[coordinates..., chunk_version]`, with a form-or-null appended under WITH DATA.
Rows ascend by cx, then cy, then cz.
SINCE compares stored producing revisions, includes retained deletions and refuses a revision below the deletion floor with `RESYNC_REQUIRED reason=history_lost floor=... epoch=...`, adding `current` when known.
A SCAN CHUNKS with SINCE requires WITH DATA when it uses WHERE or BLOCKS.
AGGREGATE returns a map from each function's lowercase name, such as `count(*)` or `sum(a)`, to its result, in statement order.
With BY CHUNK it returns an array of rows `[coordinates..., results...]`, one per chunk with a present block that matches WHERE, in coordinate order.
COUNT(*) is an integer and returns zero without matching blocks. SUM, MIN and MAX of integer columns are integers or big numbers. AVG and float SUM are doubles. Float MIN and MAX use the double wire type, with f32 values printed at f32 precision. SUM, MIN, MAX and AVG return null over no value.
See [AGGREGATE](reference/AGGREGATE.md#returns) for the rules.

## Block batches

The point-list form `GET BLOCKS (x y [z]), ... FROM table` returns an array of GET BLOCK rows or nulls, in request order, with coordinates implicit by position.
WITH VERSION wraps each entry as `[chunk_version, row_or_null]`.
WITH SCHEMA wraps the entire reply as `[schema_version, entries]` once, regardless of clause order.
The reply contains at most 1024 entries and must fit `max_response_bytes` including all RESP3 framing. If it exceeds the byte bound, the server replies with `OUT_OF_RANGE reason=response_limit`.
The server reserves output credit as the encoded reply grows.
For rectangular GET BLOCKS with TO, the reply contains chunk forms as in GET AREA.

### Block lookups by value

`GET BLOCKS FROM table WHERE condition` always returns the map `rows`, `more`, `after`, in that order. Each row is `[x, y(, z), values...]`, with signed block coordinates and the same typed values as GET BLOCK. `more` is a Boolean. `after` is a bulk string with the opaque cursor when `more` is true, otherwise null. Send it back as a quoted CQL value following AFTER. A page can contain zero rows and still have a cursor. Indexed pages use key, chunk coordinate and local block order. Scanned pages use chunk coordinate and local block order. LIMIT defaults to 1024 and accepts 1 through 1024 rows.

Table-wide lookups and opted-in rectangular GET BLOCKS WHERE over more than 16 chunks refuse an unapproved scan with INVALID_ARGUMENT and one of these keys.

- `reason=no_index` means the condition has no usable indexed conjunct or the cursor requires a scan. `columns` carries a comma-separated list of the columns named by WHERE, sorted by name, with chunk columns prefixed by `chunk.`.
- `reason=index_unavailable` means an eligible index is unavailable, for example in a transaction, on a read-only server or after run damage. It also covers a continuation whose index plan is no longer usable.
- `reason=index_candidate_limit` means the rectangular index plan exceeded its seek, candidate or chunk-read budget for the requested page. A table-wide lookup returns a continuation at its candidate or chunk-read bound.
- A malformed cursor or a cursor from another table epoch or block schema version returns INVALID_ARGUMENT. A table-wide page whose first row or framing exceeds `max_area_response_bytes` returns OUT_OF_RANGE with `reason=response_limit`.

ALLOW SCAN grants permission to scan when a usable plan is unavailable. An indexed cursor can resume using a replacement index in the same slot on the same column, within the same table epoch and block schema version. A scan cursor keeps its scan order and requires ALLOW SCAN on every page.

Without the HELLO opt-in or an explicit ALLOW SCAN, existing connections retain coordinate scans for rectangular GET BLOCKS WHERE. Rectangles covering at most 16 chunks use coordinate reads. The rectangular reply shape is unchanged in all modes.

`BUSY reason=index_changed` means an indexed publication overlapped candidate recheck. `BUSY reason=index_resource` means the run could not be read because file or system resources were temporarily exhausted. Retry the same page in either case. `BUSY reason=reply_budget` can also occur before any rows are collected when lookup working memory cannot be admitted.


`SET CHUNK ... BLOCKS` accepts up to 1024 edits and uses regular typed parameters for SET assignments.
It returns the destination chunk's version as SET CHUNK does, or null for a successful write staged in a transaction.
An IF clause that refuses the write returns `VERSION_MISMATCH current=<version>`, with current zero for a never-written chunk.
Inside a transaction, cancellation or a statement timeout before the decision leaves the read set, staged writes, and staged message as they were.

## RETURNING

SET BLOCK and DELETE BLOCK with RETURNING answer the map `{applied, version, rows}` instead of a version.
`applied` is false when IF VERSION or the IF condition refused the write; nothing changed and `rows` is empty.
`version` is the chunk's version after the write, or its current version when refused. A refusal on a never-written chunk returns null. An applied no-op deletion from a never-written chunk returns zero. Inside a transaction it is the version in the transaction's view, null for a chunk the transaction wrote.
`rows` is an array of rows `[x, y, values...]`, with z after y in a three-dimensional table, and values in the order RETURNING names them, encoded as GET BLOCK encodes them.
An OLD row comes only from a block present before the write; a NEW row holds the block as GET BLOCK reads it after the write.
SET BLOCK and DELETE BLOCK each return at most one row. The server reports the RETURNING row ceiling as `limits.max_returning_rows` and bounds a reply with a row by `max_response_bytes`. A row that takes the reply over either bound gives `OUT_OF_RANGE reason=returning_limit bound=<max_returning_rows | max_response_bytes> limit=<n>` and the write changes nothing.
The rows are read under the write's lock and the reply is written after that lock is released, row by row under the reply progress deadline.
A connection that closes after the commit point and before the whole reply arrives leaves the outcome unknown to the client: the write may be applied.
Read the block to inspect its state before deciding whether to resend the write after a lost reply.

## Write tags

`TAG $n` is the final clause of SET BLOCK, DELETE BLOCK, and every SET CHUNK form, after any IF, RETURNING, and PUBLISH clauses.
The parameter is a bulk frame of 0 to 256 bytes. A NULL tag parameter receives INVALID_ARGUMENT. A declared frame length over 256 receives `PROTOCOL reason=parameter_frame_limit` and closes the connection before the body is read.
An explicit tag overrides the HELLO `default_tag` on a standalone write, including when the explicit tag is empty.
Inside a read-write transaction, `BEGIN TAG $n` takes precedence over the HELLO default, and plain BEGIN captures that default if supplied.
All its writes use this one tag. An explicit statement tag must match byte for byte, including presence. A mismatch receives INVALID_ARGUMENT and leaves the transaction open without staging the statement.
BEGIN READ ONLY takes no TAG clause and ignores the HELLO default.

An effective tag on a write requires the table's `write_tags` feature. Before an administrator runs `ENABLE FEATURE 'write_tags'`, a write with an explicit tag receives `INVALID_ARGUMENT reason=feature_disabled`.
Tags do not change write replies or cause a commit on their own. They accompany successful changes in live delivery and durable-slot catch-up.

## Messages

`PUBLISH 'channel' message` on SET BLOCK, DELETE BLOCK or SET CHUNK publishes a message in the write's commit; see [Blocks](reference/BLOCKS.md#publish).
The reply is the write's usual reply; a write that publishes always commits, even when its data are unchanged.
Inside a transaction the write stages the message and COMMIT publishes it; a transaction publishes at most one.
The change of that commit carries the message, see [WATCH](#watch-and-durable-slots), and a slot replays it from retained history.

## Chunk form

All integers inside a form are little-endian.
The fixed 36-byte header is `CKCF`, `form_version:u16`, `flags:u16`, `chunk_version:u64`, `schema_version:u64`, `commit_time_ms:u64`, `section_count:u16`, and zero `reserved:u16`.
The form format tag is 1; flag 1 means projected block columns, and flag 2 means transaction-private state with zero producing version and time.
Each of at most 64 directory entries is `kind:u16`, zero `flags:u16`, `offset:u32`, and `length:u32`.
Kinds are strictly increasing, and section bodies are contiguous after the directory and fill the bulk value exactly.

<!-- Next free chunk form section kind is 8. -->

| Kind | Body |
| --- | --- |
| 1 Presence | One bit per block, lowest bit first, padded to a byte. |
| 2 Fixed values | Consecutive packed fixed-column arrays described by section 6. |
| 3 Null validity | One bit per block for each nullable fixed column, using section 6 offsets. |
| 4 Variable values | Entries `column_id:u32, block_index:u32, length:u32, bytes:length`. |
| 5 Chunk columns | Complete checked one-row metadata encoding. |
| 6 Block spans | `count:u32`, then fixed-column descriptors. |
| 7 Scale | `scale:u32`, `reduction:u16`, and zero `reserved:u16`. |

A block-span descriptor is six `u32` fields: stable column ID, width in bits, values offset, values length, validity offset, and validity length.
Offsets are relative to the corresponding fixed or validity body; a nonnullable descriptor has zero validity offset and length.
Descriptors follow the requested projection or schema order and cover each packed body exactly.
The local block index is `x + width * (y + height * z)`; inactive z is zero.
Section 7 marks a downsampled form from GET AREA SCALE: its presence, values and spans describe samples, one per group of blocks, with width, height and active depth each divided by `scale`.
Its reductions are 1 MAX, 2 MIN, 3 MODE, 4 FIRST and 5 ANY; see [downsampled areas](reference/CHUNKS.md#downsampled-areas).
Padding bits are zero, and absent blocks contain no retained values.
Chunk-column bodies start with `count:u32` and a directory of `column_id:u32, null_flags:u16, reserved_zero:u16, offset:u32, length:u32` entries in stable-ID order.
Flag 1 means null; all other flag bits are invalid.
Offsets are relative to the metadata body, and values follow the complete directory contiguously.
Scalar value bytes use the parameter encodings above; null values have no bytes.

Read clients validate the complete directory and may retain unknown sections or fixed types as opaque data.
SET CHUNK refuses unknown sections and section 7, and requires exactly the current schema and requested projection.
A full write replaces both domains; a projected write preserves chunk metadata and unnamed continuing block values.
The server ignores supplied producing version and time and assigns its own committed identity.
SCHEMA_MISMATCH reports a different supplied schema revision.
GET CHUNK is null only when no producing identity remains; a tombstone produces an empty form with its retained identity.

## Reply encoding

All RESP3 line prefixes end with CRLF; aggregates are followed by their encoded elements.

| Type | Encoding | Uses |
|---|---|---|
| Simple string | `+text` | OK, PONG, applied, skipped. |
| Error | `-ERR CODE key=value ... message` | Failed statement. |
| Integer | `:decimal` | Signed int64 values and unsigned values within that range. |
| Big number | `(decimal` | Exact integers outside the signed int64 range. |
| Double | `,decimal`, `,inf`, `,-inf`, `,nan` | Floating values. |
| Boolean | `#t`, `#f` | Boolean values. |
| Null | `_` | Absent block, unwritten chunk, NULL value, empty commit. |
| Bulk | `$length`, bytes, CRLF | Text, bytes, packed bits, chunk forms, metrics. |
| Array | `*count` | Rows, areas, lists. |
| Map | `%pair_count` | HELLO, DESCRIBE, scans, metadata records. |
| Push | `>count` | Change, schema and resync events. |

Unsigned values may exceed signed int64 and use big numbers; decode values and metadata without signed truncation or floating-point rounding.

## Migration replies

`MIGRATE` returns the simple string `applied` when it completes a new named unit and `skipped` when the same name and statement text are already recorded.
`SHOW MIGRATIONS` returns an array in application order with one map per visible completed unit:

| Key | Type | Value |
|---|---|---|
| `name` | Bulk | The unit's name. |
| `applied_ms` | Integer | The recorded Unix timestamp in milliseconds. |
| `user` | Bulk or null | The applying user, empty with authentication disabled and null without MANAGES USERS. |
| `statement` | Bulk | The full recorded statement text used for identity checks. |
| `outcome` | Bulk | `applied`, the outcome recorded for the unit. |
| `steps` | Array of bulk strings or null | Step text in execution order, with surrounding spaces and tabs removed. Null if the recorded statement cannot be parsed by this server. |

A `skipped` reply leaves the original record unchanged. A caller needs visibility rights for every step to see the unit. See [Migrations](reference/MIGRATIONS.md) for rights and recovery behavior.
Earlier servers return the four keys `name`, `applied_ms`, `user`, and `statement`. Clients that support those servers should accept records with both `outcome` and `steps` absent.

## WATCH and durable slots

WATCH replies with a map containing `epoch` and `revision` for its starting position.
The 32-hex-digit epoch identifies the table for a table watch and the catalog for WATCH CATALOG.
The following list notation describes push elements, rather than literal wire bytes:

- `[change, epoch, revision, commit_time_ms, user, schema_version, blocks, tag, txn, chunk_changes]`, with each block `[x, y, before, after]` or `[x, y, z, before, after]`.
- `[change, ..., chunk_changes, messages]` when the commit published a message: `messages` is an array of `[channel, message]` bulk pairs.
- `[schema, {epoch, revision, schema_version, dims, columns, chunk_columns}]`, using DESCRIBE column maps.
- `[resync, epoch, revision, parent_epoch, fork_revision]`, requesting consumer state reconstruction.
- `[progress, epoch, revision]`, marking a sender-drained cut during idle or filtered periods.
- `[catalog, epoch, revision, commit_time_ms, user, events, txn, whole]`, from WATCH CATALOG [AFTER epoch revision], with an event map of `kind`, `action`, `name`, `table` and `data` for each visible change. `whole` is true when a snapshot includes every table identity. Changes and snapshots with unread table identities carry false.
- `[replication, epoch, revision, commit_time_ms, user, schema_version, chunks, tag, txn, txn_tables]`, from WATCH table REPLICATION, with null `tag`, `txn` and `txn_tables`. Each chunk is `[cx, cy(, cz), version, kind, data]`. `kind` is `form` for a complete chunk form or null, or `rows` for `[blocks, chunk_row]`. Row values are bulk strings in parameter encoding or null.
- Replication watches extend `schema` with `checks` and `step` and receive `[collect, epoch, revision, chunks]` and `[compact, epoch, revision, before]`. See [WATCH REPLICATION](reference/FEED.md#watch-replication) for their fields and resume rules.

When no catalog change is pending for a watch, `progress` can advance it past one or more invisible revisions, as described in [WATCH CATALOG](reference/FEED.md#watch-catalog).

The `tag` in a change or chunks push is bulk bytes (possibly empty) for a tagged commit, or null for an untagged commit. `txn` is null.
A schema map gives the table's `dims`, the watched block columns, and all chunk columns of its `schema_version`.
The trailing `messages` element is specific to change and chunks pushes. Replication commits carry ten elements.
Resync lineage fields are null when no parent lineage is recorded.

Rows are in schema order. Change rows use the reply types above. Null denotes absent rows or NULL values and an anonymous user.
In ordinary changes, coordinates beyond int64 absolute range are represented as `[chunk_coordinate, local_block_offset]` on that axis.
One transaction forms one change. AREA keeps chunks inside any listed area, and a partitioned watch keeps chunks of the partitions it holds above their saved positions.
AREA drops a change that keeps no matching data, along with its message. Without AREA, COLUMNS, NO BEFORE and CHUNKS preserve messages even when there are no blocks.
Each partition watch that keeps data from a commit also receives its message. Without AREA, the watch that owns the chunk of the publishing WAL frame can receive the message even when it keeps no data.
`CHANNEL 'name' [, 'name' ...]` selects mutations that carry a message on any listed channel. It accepts up to 64 names with the same quoted syntax as PUBLISH.
A matching commit carries its message and the same data the watch would otherwise deliver with its other filters. AREA still drops a change with no data in its areas.
Schema, progress, resync and terminal output follow the usual rules. WATCH AREA keeps the channel filter.
Revisions have gaps and define order; timestamps do not.
AFTER can resume at a progress revision within the retained prefix, including a gap without a change frame.

Only UNWATCH, WATCH AREA, and ACK on a slot watch are accepted while streaming; another statement receives PROTOCOL and closes.
WATCH AREA replaces the areas of an ordinary table watch without SLOT and replies `{epoch, revision}` after the pushes sent with the old areas, including buffered CHUNKS pushes.
Later pushes carry changes after that revision in the new areas, as described in [feed statements](reference/FEED.md#returns).
If the watch needs to resync while draining the old areas, the reply precedes the resync.
On a catalog, slot, or replication watch, WATCH AREA returns INVALID_ARGUMENT and leaves the stream open. A replication watch continues streaming the whole table.
Lines sent after WATCH before its reply are read by the stream the same way.
UNWATCH replies OK after the last push, then ordinary statements resume. An ordinary subscription is removed and its configured linger policy takes effect before OK.
On a plain TCP connection, a client can end its write side after sending UNWATCH and keep reading the queued pushes and OK.
ACK has no success reply and cannot exceed the last fully sent change, progress push or accepted start position.
Schema and resync pushes never advance its bound.
Slot progress cannot pass the durable frontier or changes not yet queued ahead of it.

A decreasing ACK or one beyond the last fully sent eligible position receives INVALID_ARGUMENT and leaves the watch open.
With ACK TIMEOUT, the server attempts `TIMEOUT reason=ack_timeout` at a clean frame boundary before closing. A partial frame or stalled transport can close without an error frame.
Slot pushes stop at the persisted durable frontier. See [durable slots](reference/FEED.md#notes) for ACK persistence and batching.
SHOW SLOTS reports the saved `acked` revision, the durable `revision`, lag, retained bytes, attachment, peer address, ACK age, loss state, filters, and owner.
The `partitions` array follows `owner` and contains one `{partition, acked, attached, peer, last_ack_ms}` map per partition, in partition number order.
Each partition's `peer` and `last_ack_ms` describe its current watch and are null while unattached. Peer visibility follows the top-level rule. ACK age is null before the watch's first accepted ACK.
The slot's `acked` is the lowest partition position.
See [SHOW SLOTS](reference/FEED.md#returns) and its [notes](reference/FEED.md#notes) for when `peer`, `last_ack_ms` and `filters.areas` are null.
CREATE SLOT persists its channel filter. WATCH SLOT inherits an omitted CHANNEL clause and requires an explicitly supplied set to equal the stored set, ignoring order and repeats.
Standalone CREATE SLOT and DROP SLOT accept `IF EPOCH 'epoch'` after the table name. The quoted epoch has 32 hexadecimal digits.
A different epoch returns INVALID_ARGUMENT before any slot change, including with IF EXISTS or IF NOT EXISTS. The check and slot operation address the same table object.
CHUNKS pushes use `[chunks,epoch,revision,commit_time_ms,user,schema_version,chunks,tag,txn]`.
A CHUNKS push of a commit that published a message appends `messages` after `txn`.
Each chunk is `[cx,cy,version,form_or_null]` or `[cx,cy,cz,version,form_or_null]`; a null form represents deletion.
Forms match GET CHUNK for that exact commit and projection; later writes cannot change queued bytes.
Every nonnull form retains that chunk's producing version and time, which can precede the enclosing feed entry.
Each `chunk_changes` row contains the active chunk coordinates followed by complete before and after metadata rows.
A null metadata before row means no prior written identity, or NO BEFORE was requested. NO BEFORE encodes both block and metadata before positions as null.
Block projections preserve all metadata columns; empty metadata domains emit no metadata-change rows.
CHUNKS pushes that carry a tag are delivered individually, including when the watch is lagging.

A slot permits one watch per partition; a slot created without PARTITIONS has one, and `WATCH ... SLOT 's' PARTITION p, ...` holds some partitions of a partitioned slot, see [partitions](reference/FEED.md#partitions).
A watch asking for a partition another watch holds receives SLOT_BUSY, and a lost slot receives SLOT_LOST.
Manual slot watches release their claim before the terminal reply or connection closure for lost access, an ACK timeout, or an output deadline, so a new WATCH can claim it immediately.
A slot belongs to its owner; another user needs ADMIN on `*` to watch it, see [feed statements](reference/FEED.md#arguments).

### Slot members

`WATCH t SLOT 's' MEMBER 'name' ACK TIMEOUT ms` joins a slot with at least two partitions. MEMBER takes a quoted slot-style name and disallows PARTITION, AFTER and TAKEOVER.
The timeout is 1 to 2147483647 milliseconds. A member rejoining after rebalance uses the same name and timeout.
The reply is `{epoch, revision, generation, partitions}`. The generation is an opaque bulk string that identifies this WATCH and includes the table writer's incarnation. The `partitions` array contains the sorted, nonempty list of partition numbers the watch owns.
The watch starts at the lowest saved position among its assignments and skips entries at or below each partition's saved position. Each partition's changes stream in revision order.

For members, send `ACK revision GENERATION 'generation'`. Valid ACKs have no success reply and apply only to the partitions of that generation. A missing or mismatched generation on a live member watch, or any generation on a manual watch, receives `INVALID_ARGUMENT reason=slot_generation`. This also rejects a token from an earlier writer after a restart.
When a member's assignment changes, the server fences that generation against further ACKs, saves its accepted ACKs, discards unsent feed output, and sends the terminal push `[rebalance, epoch, revision]`. The revision is the lowest saved position of the finishing watch's partitions.
The connection returns to ordinary statements after the push. The server closes the connection if a partial frame or a pinned TLS write prevents a push at a frame boundary, or if the push cannot be sent immediately.
A queued rebalance still ends the old watch if the slot is dropped before the push is sent.
A joining watch enters its irreversible statement decision just before publishing the assignment and fencing any donor watches. Cancellation before that decision leaves the membership unchanged. After the decision, CANCEL returns false while the watch waits for the old transports to finish and their accepted ACKs to be saved.
The membership decision is in memory. An authenticated WATCH marks the catalog only when it binds the slot's first owner.
Already sent, unacknowledged mutations can replay from the new owner's saved partition position. The old generation cannot acknowledge them after the fence.

UNWATCH leaves the group. If UNWATCH takes effect before a concurrent rebalance fences the generation, the connection receives the remaining queued frames and OK. A successor waits for that transport to retire.
An ACK deadline expires from the time the oldest unacknowledged mutation was fully sent, using the server's monotonic clock. A live watch receives best-effort `TIMEOUT reason=ack_timeout` and leaves when its socket closes.
A member's transport closes when queued output makes no write progress for `--client-io-timeout-ms`, including within-share output. The deadline is suspended while the server pauses writes for rebalance.
Once the successful WATCH reply has been sent, a disconnect reserves the assignment for the ACK timeout from detection unless rebalance already fenced the generation or its ACK deadline already expired. This includes closure before the feed loop starts. A member returning from rebalance has the same timeout after the old stream ends to rejoin.
`SLOT_BUSY reason=member_busy` means the member name already has a watch or is reserved after a disconnect. `SLOT_BUSY reason=group_full` means there is no unreserved partition for a new member. Manual watches and member groups are mutually exclusive on the same slot. A manual watch of a slot with a group receives `SLOT_BUSY reason=group_active`.
Assignments and generations live in memory. A restart keeps the saved per-partition positions. See [Member groups](reference/FEED.md#member-groups).

### Ending a watch

DROP TABLE ends watches with NO_TABLE; a fenced or recovered table ends them with INTERNAL, and a new WATCH resumes; watches have no idle timeout.
SWAP TABLES and RENAME TO end watches with INTERNAL `watched table was swapped; watch it again` or `watched table was renamed; watch it again`; watch the table by its name from the saved position.
On Windows, SWAP TABLES requires the exclusive writer lock and returns `OK` when both names serve the swapped tables durably. An interrupted swap can return INTERNAL and fence both names until RECOVER TABLE or a writer restart.
Losing READ on the table ends an ordinary or slot watch with a best-effort `NO_TABLE reason=watch_access_lost`. The same reply ends a watch of another user's slot after loss of ADMIN on `*`. An open replication watch loses access with best-effort `PERMISSION_DENIED reason=watch_access_lost right=REPLICATION table=*`. A dropped user receives a best-effort `AUTH_REQUIRED reason=user_dropped`. See [users](USERS.md#rights).
See [change feed](CHANGE_FEED.md) for catch-up, resync, retention and consumer recovery.

## Errors and URIs

PROTOCOL, AUTH_REQUIRED and AUTH_FAILED describe greeting/authentication failures.
`AUTH_REQUIRED reason=user_dropped` answers a statement on a connection whose user was dropped, and the connection closes.
UNKNOWN_COMMAND identifies an unavailable statement.
SYNTAX, INVALID_ARGUMENT and OUT_OF_RANGE describe parsing, validation and response/ledger limits.
INVALID_ARGUMENT also refuses a statement the server configuration rules out, such as a write on a server started with `--read-only`.
RESTORE TABLE returns INVALID_ARGUMENT naming the requested backup if its path under `--backup-dir` is missing.
PERMISSION_DENIED includes `right` and `table`. The decoded `right` names the required grant, such as `WRITE` or `MANAGES USERS`. Alternatives use ` or `. Combined requirements use ` and ` with parentheses for grouping.
`table` gives the table name, `*` for a wildcard grant, or an empty value when the check has no specific table scope. `MIGRATION ACCESS` refers to the permissions for a recorded migration and carries an empty `table` to keep its targets private.
RESTORE TABLE can report `right=MANAGES USERS or ADMIN on * or (BACKUP and ADMIN on table)` with the destination name in `table`. In that expression, `on table` refers to the named destination. If the user has BACKUP and lacks ADMIN on the destination, the reply gives `right=ADMIN` and the destination name.
NO_TABLE also hides tables on which a user has no rights.

GET AREA and GET BLOCKS with TO require LIMIT to be an unsigned 64-bit integer. A malformed value, including a negative integer, returns SYNTAX.
An unpaged selector that exceeds `limits.max_area_chunks` or a parsed LIMIT outside `1` through that maximum returns INVALID_ARGUMENT with the configured maximum in the message.

TABLE_EXISTS, VERSION_MISMATCH, CONDITION_FAILED and SCHEMA_MISMATCH leave rejected operations unapplied.
Errors contain a code, structured keys, and optional diagnostic text.
Keys precede text; percent escapes encode whitespace, `%`, `=`, and non-ASCII bytes in values.
Every error includes `reason`; additional keys identify versions, options, publication stages, or retry delays.
Clients classify errors by code and structured keys and preserve unknown keys.

Disjoint block changes in one chunk can commit with separate revisions. [Transaction statements](reference/TRANSACTION_STATEMENTS.md)

| Retry class | Codes | Action |
| --- | --- | --- |
| reread | VERSION_MISMATCH, CONDITION_FAILED, SCHEMA_MISMATCH | Refresh the version or schema before retrying. |
| rerun | CONFLICT | Restart the whole transaction. |
| backoff | BUSY, DISK_FULL, RATE_LIMITED | Resolve load, free space, or wait for `retry_after_ms`. |
| unknown_outcome | OUTCOME_UNKNOWN | Inspect recovery state; never retry automatically. |
| fatal | All other and unknown codes | Correct the request or resolve the reported condition. |

MIGRATION_MISMATCH identifies different text under a recorded migration name.
MIGRATE returns SYNTAX with the step number for data writes and unknown commands inside a unit. Metadata steps that name different tables or grant targets receive INVALID_ARGUMENT. A refused unit executes no steps and adds no SHOW MIGRATIONS row. See [Migrations](reference/MIGRATIONS.md).
CHECK_FAILED includes `check`, the CHECK constraint a write or ADD CHECK found false; nothing changes.
SLOT_BUSY identifies an attached requested partition or a takeover in progress. SLOT_LOST identifies unavailable retained history, a dropped projected column or a slot removed during a watch.
`BUSY reason=large_chunk_cache_full` means a new large-chunk cache container could not fit in the shared pool; the request applied no mutation.
`DISK_FULL reason=min_free_disk` refuses a request before it changes anything and reports `available` and `limit` when free space is below `--min-free-disk-bytes`.
`DISK_FULL reason=max_disk_bytes` also leaves the request unapplied and reports `table`, `used` and `limit` when the table's files reach its option.
`DISK_FULL reason=disk_full` means the file system reported no space and leaves ordinary block and chunk writes and transaction commits unapplied ([durability](DURABILITY_CONTRACT.md#disk-full)).
This also covers a WAL write or close during eviction when the WAL can be cut back successfully. The request that triggered eviction stops before applying a mutation.
BACKUP TO and RESTORE TABLE also return `DISK_FULL reason=disk_full` when copied-file I/O reports that the filesystem is full. BACKUP TO also reports this error if the filesystem is full when it replaces a staging file.
A catalog change can report `reason=disk_full` after publication, such as when a rename completes but its directory sync fails, so inspect the catalog state before retrying.
`schema_filter` identifies a lost stable-ID projection, and `retention_limit` identifies retained-history overflow.
SLOT_LOST reports these values in `reason` when opening a watch or in `slot_reason` when ending an open watch with a known loss cause.
SHOW SLOTS adds `lost_reason` (null while healthy), a `filters` map, and `owner` (shown to that user and to MANAGES USERS; null otherwise or for a slot without a recorded owner).
The seven keys in the `filters` map are `area`, `areas`, `column_ids`, `columns`, `no_before`, `chunks`, and `channels`. The keys are in that order. Catalog slot records use the same map.

`area` holds the bounds when there is exactly one area and is null otherwise.
`areas` lists the distinct area bounds sorted by first coordinate and then by last coordinate, and is null when there is no area filter.
`channels` lists the distinct names in lexical order, or is null when there is no channel filter.
Projected names and IDs are aligned arrays in declared order.
Both fields are null when there is no projection.
A dropped column keeps its ID and has a null display name.
Area bounds are signed `[x0,y0,x1,y1]` in 2D or `[x0,y0,z0,x1,y1,z1]` in 3D, with inclusive endpoints.
Both flags are booleans.
VERSION_MISMATCH, CONDITION_FAILED and SCHEMA_MISMATCH include `current`, the chunk or schema version; schema rejection also includes `actual` and `table`.
RATE_LIMITED authentication bans include remaining `retry_after_ms`.
Per-user admission refusals also return RATE_LIMITED with `retry_after_ms`, using `reason=max_connections` for login and `reason=statements_per_sec` for statement admission.
OUTCOME_UNKNOWN includes `stage` and requires writer recovery before retrying ([durability](DURABILITY_CONTRACT.md)).
An unknown barrier outcome during FLUSH WAL, SWAP TABLES or ALTER TABLE ... RENAME TO includes the affected `table`.
A failed barrier sync reports `stage=barrier_sync`. A failed WAL append repair reports `stage=wal_append_repair`.
FLUSH WAL waits for all serving tables' barriers and reports an unknown outcome if any occurred, otherwise it reports the first definite error.
A table fenced by an overlapping rollback-boundary sync failure cannot complete a FLUSH WAL barrier or advance its slot frontier.
SWAP TABLES stops at its first failed barrier.
SHOW STATUS and DESCRIBE expose the fence, and RECOVER TABLE or a writer restart runs recovery before another barrier can succeed.
INTERNAL reports other operational failures without exposing internal diagnostics.
If WAL repair or a required sync for earlier acknowledgements fails while establishing a rollback boundary, the pending conditional write or COMMIT reports INTERNAL and applies nothing. The table requires recovery.
A conditional write whose WAL append repair fails under a rollback intent also reports INTERNAL and is rolled back locally or during recovery.
APPLY answers INTERNAL while the follower is fenced, including after a snapshot generation publication fails and the push's revision is already visible.

```text
-ERR SCHEMA_MISMATCH current=2 actual=1 table=world reason=schema_mismatch the chunk was encoded for schema version 1; use DESCRIBE world and encode the chunk again with the current columns
```


Client URIs use `chunk://user:password@host:4242/` or `chunks://user:password@host:4242/`; percent escapes encode reserved credential characters.
Enclose an IPv6 literal in brackets, as in `chunk://user:password@[::1]:4242/`. Explicit ports are decimal digits.
A URI path selects a client's default table; wire statements still name the table explicitly.

Slot takeover fences old ACK validation, persists the accepted ACK, and closes the old socket before publishing its replacement claim.
The replaced watch receives best-effort `KILLED reason=slot_takeover`; partial or pinned TLS output closes without an injected error.
Once a WATCH SLOT success reply arrives, an authorized TAKEOVER can target that watch immediately, including before its first push.
A request overlapping a pending takeover reservation receives `SLOT_BUSY reason=takeover_pending`.
TAKEOVER can also receive that reason while the holder is still preparing its WATCH success reply or returning its connection after UNWATCH.

An ambiguous durable-slot metadata publication reports `OUTCOME_UNKNOWN stage=slot_records` and fences table writes until recovery.
Takeover propagates this outcome to the replacement instead of installing a new watch after failed ACK publication.

## Connection-closing replies

A reply with a reason below is terminal. Requests pipelined behind it are not executed.
An ordinary error can use the same code and leave the connection usable, including PROTOCOL for a repeated HELLO on an authenticated session, BUSY with `reason=reply_budget`, and CANCELLED with `reason=cancelled`.

| Reason | Reply code | When the server closes |
| --- | --- | --- |
| `hello_required` | PROTOCOL | A statement arrives before HELLO 3 or HELLO gives an unsupported version. |
| `auth_without_hello` | PROTOCOL | AUTH arrives without a pending SCRAM exchange. |
| `hello_parameter_limit` | PROTOCOL | An initial HELLO names more than 12 parameters. |
| `hello_timeout` | PROTOCOL | The greeting is incomplete at the handshake deadline. |
| `handshake_limit` | BUSY | A plaintext connection exceeds the per-address limit for concurrent handshakes. |
| `auth_failure_limit` | The code of the failed login attempt | A failed HELLO or AUTH reaches the connection's failure limit. `login_reason` gives the underlying error reason. |
| `auth_ban` | RATE_LIMITED | The login source is banned. `retry_after_ms` gives the remaining delay. |
| `user_dropped` | AUTH_REQUIRED | The session's authenticated user was dropped. This includes an open watch. |
| `request_line_limit` | PROTOCOL | A request line exceeds its byte limit. |
| `request_line_budget` | BUSY | The shared data request-line pool cannot admit the line. |
| `input_budget` | BUSY | Input credit is unavailable at login or is not granted by the wait deadline after login. |
| `aggregate_input_limit` | PROTOCOL | The request's planned retained and discard sizes exceed the entire applicable input credit pool. |
| `statement_parameter_limit` | INVALID_ARGUMENT | The sum of declared parameter body lengths exceeds the statement's combined byte limit. |
| `parameter_frame_limit` | PROTOCOL | A declared parameter body length exceeds the bound for that frame. |
| `parameter_framing` | PROTOCOL | Parameter framing is invalid, or parameter bytes that would be discarded exceed the configured limit. |
| `parameter_timeout` | PROTOCOL | A parameter frame misses its input deadline after login. |
| `closing_reply_budget` | BUSY | The listing reserve is full when sending a control reply that would already close the connection. |
| `connection_killed` | CANCELLED | A kill stopped the statement before its commit decision and a refusal could be sent. `applied=false`. |
| `self_kill` | Successful KILL CONNECTION map | The session successfully killed itself. |
| `backup_stream_pipeline` | INVALID_ARGUMENT | BACKUP STREAM finds another request already buffered before it starts. |
| `watch_protocol` | PROTOCOL | An open watch receives invalid or disallowed input. |
| `watch_access_lost` | NO_TABLE, PERMISSION_DENIED | The open watch's authorization is revoked. |
| `watch_table_dropped` | NO_TABLE | The table of a non-slot watch was dropped. |
| `watch_feed_failed` | INTERNAL | A table or catalog watch feed fails or stops, or the watched table leaves service for recovery, migration recovery, rename, swap, or promotion. |
| `slot_watch_failed` | INTERNAL, NO_TABLE, OUT_OF_RANGE, OUTCOME_UNKNOWN, SLOT_LOST | An open slot watch fails. `slot_reason` gives the known loss cause and `stage` gives the publication stage when applicable. |
| `ack_timeout` | TIMEOUT | The oldest outstanding slot mutation reached its ACK deadline. |
| `slot_takeover` | KILLED | Another connection took over the slot. |

Transport failure, a deadline with no reply to write, and an asynchronous KILL can close a socket without a terminal reply. An already-started reply or stream can also be interrupted. A completed ordinary reply can precede an asynchronous KILL, including the reply of a statement that entered its commit decision.
