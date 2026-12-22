# Protocol foundation: reply shapes and compatibility

This defines the A1–A9 and G7 protocol contracts for the protocol foundation.
The interfaces below let later features extend replies without moving known fields.

## Values and extension rules (A1, A5)

Notation below describes decoded RESP3 values, not CQL syntax.
An epoch is the existing 16-byte identity represented by 32 lowercase hexadecimal characters.
A revision, schema version, connection id, timestamp and transaction id are unsigned integers; coordinates remain signed.
`null` means RESP3 null, strings naming fields or push kinds are bulk strings, and forms/tags are bulk bytes.

- Ordinary arrays and push arrays accept at least the known length and ignore trailing fields, including nested fixed-prefix entries.
- Schema-sized rows require at least the described column count and ignore additional trailing values; known columns retain their declared positions.
- Maps ignore unknown keys; an unknown push is fully decoded under existing depth/byte bounds, then ignored without consuming an ordinary reply.
- An unknown push never advances a client's delivered or ACK position; malformed RESP framing remains a protocol error.
- Known fields retain their types and positions throughout 2.x; an ordinary reply changes shape only after an explicit clause or HELLO option.
- Unknown DESCRIBE column types retain their type text and return raw bulk bytes for that column alone; known columns keep typed decoding.
- Integers in the signed int64 range use `:<decimal>\r\n`; integers outside it use `(<decimal>\r\n`, including future negative i128 sums.
- Go retains exact integers with `math/big.Int` plus checked int64/uint64 accessors; JS uses `bigint` above its exact number range.
- CLI JSON emits integer numbers within inclusive `[-9007199254740991,9007199254740991]` and decimal strings outside that range, consistently for values, metadata and errors.

The WATCH map and schema-map push replace the inspected development shapes in this coordinated server/client change.
Existing ordinary replies otherwise remain unchanged; no version string selects a new shape.
Clients can accept legacy WATCH/schema/change shapes when talking to older development servers, without weakening validation of new shapes.

## Handshake and session ownership (A2)

Syntax is `HELLO 3 [USER name $1] [WITH key = value, ...]`.
The authenticated reply retains `protocol`, `server_version`, `server_signature`, `max_line_bytes`, `max_parameters`, `max_area_chunks`, `max_response_bytes`, and `max_scan_limit`.
It adds the following fields; the SCRAM intermediate exchange remains unchanged, and negotiated options become visible only after successful authentication.

| Field | Shape and meaning |
| --- | --- |
| `connection_id` | Nonzero u64, unique during this server process; not a durable idempotency id. |
| `features` | Array of supported protocol capability names; these differ from enabled on-disk features. |
| `options` | Map of actually applied option names to effective values. |
| `not_applied` | Map of ignored requested names to `{reason}`; unknown names use `reason=unknown_option`. |
| `idle_timeout_ms` | Effective configured idle timeout; current default 60000. |
| `limits` | Map containing all ten limits below. |
| `replication` | Map with `role`, `read_only` and, in managed directories, `group`. |

Known options are `client_name` (UTF-8 text up to 8192 bytes or `--max-line-bytes` when smaller), `statement_timeout_ms` (0–86400000, zero disables the timeout), `default_tag` (up to 256 bytes) and `block_value_lookup` (Boolean, default false).

Names are case-insensitive and normalized to lowercase; duplicate names are `INVALID_ARGUMENT reason=duplicate_option`.
Invalid known values are `INVALID_ARGUMENT reason=option_value option=<name>`, not authentication failures.
Unknown options are lexically parsed, accepted and reported as not applied; they never increment authentication-failure counters.
Parameters in WITH follow the same framing rules as all other parameters, independently of SCRAM's authentication parameter.

Before authentication HELLO carries at most 12 parameters including the SCRAM message. More receive PROTOCOL and close the connection without reading the frames.

Unset session options use server defaults where applicable.
An explicit TAG on a standalone write or BEGIN overrides `default_tag`, including an empty tag. Inside a transaction, a statement tag must match the tag chosen by BEGIN.

| Limit key | Value and ownership |
| --- | --- |
| `max_area_chunks` | Configured requested-cell limit per area/page, default 4096. |
| `max_area_response_bytes` | Configured complete response-byte limit, default 67108864. |
| `txn_max_written_chunks` | Configured statement/commit admission, default 1024; historical intent decoding validates its checked extent independently. |
| `txn_max_read_chunks` | Configured statement/commit admission, default 8192. |
| `max_watches` | Effective server configuration; current default 64. |
| `max_returning_rows` | 65536, the most rows one RETURNING answers (E4). |
| `max_expression_nodes` | 256, the ceiling from E1 for the expressions of SET BLOCK, DELETE BLOCK and area writes and the WHERE of GET AREA, GET BLOCKS, AGGREGATE and SCAN CHUNKS. |
| `max_message_bytes` | 16384 bytes per published message. |
| `request_id_window_ms` | Configured time the results of [request IDs](../protocol/request-ids.md) stay known, default 600000. |
| `request_id_max_bytes` | Configured bytes of those results together, default 67108864. |

HELLO advertises the names listed in the [protocol reference](../protocol/hello-features.md). The expression grammar and CHUNKS coalescing are implemented and have no `expressions` or `feed_coalescing` capability names.
The connection model reports the effective statement timeout in `options`. A supplied default tag appears in `options` if `write_tags` is enabled in the directory at HELLO. Before activation it appears in `not_applied` with `reason=feature_disabled`.
The current write path stores tags in [WAL frame metadata](../storage-format/wal-frames.md#frames-and-records).

## Grammar-independent framing (A3)

One lexical pass counts every occurrence of `$` followed by decimal digits outside quoted literals and identifiers.
It recognizes single-quoted literals, doubled quote escapes, `x'…'`, `b'…'`, and the specified double-quoted identifiers.
Malformed non-quote tokens do not stop this pass; an unterminated quote occupies the rest of the request line.
`$` without digits is not a parameter token; `$0` and oversized indices are tokens for framing but invalid for statement semantics.

The count determines how many following bulk frames to consume, independently of the maximum numeric index.
For valid unique contiguous parameters, frames retain their existing numeric-index order: frame 1 binds $1 even when $2 appears first in the text.
Only the drain of a rejected statement treats that many frames as opaque input without binding indices.
The current semantic rule remains: indices are unique, contiguous and start at 1; repeated or gapped references fail with SYNTAX after draining their occurrence count.
Thus `bad $1 $1` drains two frames, and `bad $3` drains one; neither uses the maximum index as its frame count.
Quoted `'$9'` drains none, even on an otherwise invalid statement.
Clients use this lexical count when sending arbitrary statements, rather than guessing intended parameters after a malformed quote.

Parsed, resolvable statements retain per-column and aggregate parameter bounds, checked before allocating payloads.
Parse failures, unknown commands and failures to resolve parameter types drain frames under `--max-unparsed-parameter-bytes`, default 1048576 payload bytes in aggregate.
Draining uses bounded scratch storage and checked length arithmetic; it never allocates the advertised frame length.
After a successful drain the server returns exactly one SYNTAX, UNKNOWN_COMMAND or semantic error and reads the next request.

A typed frame above its individual limit or a framing error receives PROTOCOL and closes the connection. Exceeding the combined payload bound closes the connection with `INVALID_ARGUMENT reason=statement_parameter_limit`. See [Connection-closing replies](../protocol/connection-closing-replies.md).

## Errors and outcomes (A4)

The wire form is `-ERR CODE [key=value ...] [free text]\r\n`.

Keys precede free text. See [error encoding](../protocol/errors.md) for escaping and the default `reason`.

Clients expose `code`, known typed keys, unknown keys for diagnostics, message and retry class; classification never depends on free text.
Unknown codes are generic fatal errors; malformed escape sequences remain opaque diagnostic values, rather than changing classification.

| Class | Codes | CLI exit |
| --- | --- | --- |
| `reread` | VERSION_MISMATCH, CONDITION_FAILED, SCHEMA_MISMATCH | 2 |
| `rerun` | CONFLICT, exclusively transaction conflicts | 3 |
| `backoff` | BUSY for server load, DISK_FULL, RATE_LIMITED | 4 |
| `unknown_outcome` | OUTCOME_UNKNOWN | 5 |
| `fatal` | Every other or unknown code; includes MIGRATION_MISMATCH, SLOT_BUSY, CHECK_FAILED, CANCELLED, TIMEOUT, KILLED | 1 |

Success exits 0; CLI local usage errors use fatal exit 1.
`--json` emits `{error:{code,class,keys,message}}` and preserves exact numeric metadata.
Known keys include `reason`, `table`, `column`, `current`, `expected`, `actual`, `epoch`, `revision`, `connection_id`, `retry_after_ms`, and `stage`.
VERSION_MISMATCH and SCHEMA_MISMATCH preserve `current=<version>`; E3's CONDITION_FAILED also carries `current=<version>`.
Additional expected/actual metadata may supplement those keys, never replace them; migration reuse becomes MIGRATION_MISMATCH, and an attached slot becomes SLOT_BUSY.

OUTCOME_UNKNOWN records the failed publication stage. Inspect recovery state before deciding whether to retry.

CANCELLED/TIMEOUT caused by statement cancellation always mean not applied; after the commit point the statement returns its actual outcome.
A lost connection after a write was sent is likewise not evidence that the write was unapplied.

## Read shapes and ordered positions (A6, A7)

DESCRIBE includes `epoch`, `revision`, `dims` (2 or 3) and `chunk_columns` (empty if none are defined).

The existing `version` remains the schema version, distinct from the table commit revision.

A chunk's stored version is its producing commit revision. Ordinary table reads can report a higher [name floor](../protocol/read-metadata.md) after a name change or restore.

DESCRIBE's revision is the completed frontier, never the largest allocated revision or a per-chunk counter.

DESCRIBE returns null for revision on a read-only server or a fenced table with available metadata.

On a healthy writer DESCRIBE returns the numeric frontier from the existing producer registry, without cross-process scanning or write bookkeeping.

Aborted/reserved revisions become terminal gaps; the frontier may cross them only after they cannot produce a later commit.
The existing clock-then-producer-bound sampling order must be preserved, including recovery's reserved ceiling; outstanding producers prevent frontier advancement.
DESCRIBE computes this without creating a feed, archive worker or per-write optional bookkeeping for an unwatched table.
Read-write opening refuses missing clock and initialized-marker records when chunk artifacts or a capped startup inventory prevent proving fresh initialization.
The refusal precedes recovery-record publication; restore a consistent backup or reinitialize the whole store.
Manifest-only initialization remains valid, and read-only inspection keeps its unknown frontier null.

| Statement clauses | Reply |
| --- | --- |
| GET BLOCK, none | Existing `[values…]` or null. |
| GET BLOCK WITH VERSION | `[chunk_version, row_or_null]`. |
| GET BLOCK WITH SCHEMA | `[schema_version, row_or_null]`. |
| GET BLOCK WITH VERSION WITH SCHEMA | `[chunk_version, schema_version, row_or_null]`, regardless of clause order. |
| GET AREA without paging | Array of `[cx, cy, form]` or `[cx, cy, cz, form]` entries. |
| GET AREA WITH SCHEMA without paging | `[schema_version, entries]`. |
| GET AREA with LIMIT or AFTER | [Page map](../protocol/area-paging.md), wrapped in `[schema_version, page]` with WITH SCHEMA. |

Row, version and schema metadata are captured under the same table lease and chunk read/snapshot boundary.
An absent block with a retained committed chunk version still returns that version.
The version is null when no committed version remains retained, including never-written chunks and identities forgotten by tombstone compaction.
Collection itself preserves the producing version and time in a retained tombstone.
An empty or torn WAL header alone is not a committed version.
For transaction-private modified chunks the version is null, because no commit produced those private values yet; the committed snapshot version remains available before modification.
Schema is known even when a block is absent or an area is empty; an empty area is `[]`, never a null payload.
A 3D area entry is `[cx,cy,cz,form]`; dimensions select the coordinate prefix before trailing extensions are ignored.
Area reads keep their existing consistency semantics across chunks; WITH SCHEMA does not invent an atomic multi-chunk snapshot.

## Push envelopes (A1, A8, A9)

Every unsolicited event is a RESP3 push whose first element is its kind.
The schema payload is a map inside a two-element push: `>2`, bulk `schema`, then a RESP3 map.
A naked map would be indistinguishable from an ordinary reply, so it is not the wire container.

| Kind | Known prefix |
| --- | --- |
| WATCH ordinary reply | Map `{epoch, revision}` with the established starting completed position. |
| WATCH MEMBER reply | Map `{epoch,revision,generation,partitions}`. |
| `rebalance` | `[rebalance,epoch,revision]` ends a member watch. |
| `schema` | `[schema, {epoch,revision,schema_version,dims,columns,chunk_columns}]`. |
| `change` | `[change,epoch,revision,commit_time_ms,user,schema_version,blocks,tag,txn,chunk_changes]`. |
| `progress` | `[progress,epoch,revision]`. |
| `resync` | `[resync,epoch,revision,parent_epoch,fork_revision]`. |
| `chunks` | `[chunks,epoch,revision,commit_time_ms,user,schema_version,chunks,tag,txn]`. |
| `catalog` | `[catalog,epoch,revision,commit_time_ms,user,events,txn,whole,marker]`. |
| `replication` | `[replication,epoch,revision,commit_time_ms,user,schema_version,chunks,tag,txn,txn_tables]`. |
| `collect` | `[collect,epoch,revision,chunks]`. |
| `compact` | `[compact,epoch,revision,before]`. |

`columns` and `chunk_columns` use the existing column-description maps; unknown map keys and type names follow A1.
Block entries are `[x,y,before,after]` in 2D or `[x,y,z,before,after]` in 3D.
Chunk-change entries are `[cx,cy,before,after]` or `[cx,cy,cz,before,after]`; before/after are chunk-column rows or null.
Chunk push entries are `[cx,cy,version,form_or_null]` or `[cx,cy,cz,version,form_or_null]`; null form denotes deletion.
Block axes retain the existing integer-or-`[chunk,local]` representation when an absolute position exceeds int64; chunk axes are signed int64.
Catalog events are extensible maps with `kind`, `action`, `name`, `table`, and `data`; irrelevant keys are null and unknown keys are ignored.

The [catalog reference](../reference/feed/watch-catalog.md#watch-catalog) defines the marker, event data maps and authorization. [Replication watches](../reference/feed/watch-replication.md) add `checks` and `step` to schema pushes.

`txn` holds the directory transaction ID of a commit that changed several tables and is null for other commits. Change and chunks pushes carry the commit's tag or null and can append a [messages array](../protocol/messages.md). A push with a `txn` also appends `txn_tables`. See [group pushes](REPLICATION_FEED.md#group-pushes).

## Progress and durable consumer ownership (A8)

Progress advertises the completed frontier when changes were filtered or the table was idle, at most once per `--feed-progress-ms` (default 1000).
A slot's progress cannot pass its durable frontier; it cannot pass changes that must still be sent to that watch.
Change, chunks and progress revisions become ACK-eligible only after their entire frames have been written, not after encoding or queueing.
Clients update their delivered bound only after returning that event to the application; schema/resync/unknown and reserved catalog events do not advance it.

ACK is monotonic in the watch epoch. The upper bound starts at the accepted WATCH position and advances with fully sent change, chunks and progress pushes. A member ACK must also supply its [generation](../protocol/slot-members.md).

A `chunks` push carries mutations exactly like `change`, so a fully written `chunks` frame delivered to the application is ACK-eligible and starts (or keeps) the deadline of the oldest unacknowledged mutation; progress stays ACK-eligible but never starts or extends the timeout; schema, resync and unknown pushes move nothing.

CREATE SLOT persists normalized AREA, COLUMNS, CHANNEL, NO BEFORE and CHUNKS filters with its ACK position.
WATCH omitting filters inherits them; explicitly supplied filters must match exactly after canonicalization, or return INVALID_ARGUMENT reason=slot_filters.
Column projections persist stable column ids in declared order; equivalent area bounds normalize identically, independent of spelling.
Channel filters persist distinct names in lexical order.
A dropped projected column makes the slot lost with reason=schema_filter; it never silently broadens or changes the projection.
Changing filters requires creating a different slot; IF NOT EXISTS must compare filters rather than silently accept incompatible existing state.

Watches and slots can select several areas. Ordinary watches and unpartitioned slots can coalesce CHUNKS pushes for lagging consumers.

The chunk push prefix is selected by dims and does not depend on the form format.

CREATE SLOT accepts an AREA list, COLUMNS, CHANNEL, NO BEFORE, CHUNKS, OWNER and PARTITIONS, each once in any order after `ON table`.
OWNER names the user the slot belongs to, by default the user running CREATE SLOT; IF NOT EXISTS with OWNER also requires an existing slot to have that owner, or returns INVALID_ARGUMENT reason=slot_filters.
PARTITIONS fixes the count at creation. A WATCH SLOT can hold a subset, and ACK advances each partition it holds. See [Slot partitions](SLOT_PARTITIONS.md).

SHOW SLOTS includes `table`, `name`, `epoch`, `acked`, `revision`, `lag_revisions`, `retained_bytes`, `lost`, `attached`, `peer`, `last_ack_ms` and the following fields.

| Key | Shape |
| --- | --- |
| `filters` | Map `{area,areas,column_ids,columns,no_before,chunks,channels}`. |
| `filters.area` | The sole area, or null for none or several. |
| `filters.areas` | Null for the whole table. Otherwise, the list of areas, each with signed lower and upper coordinates and inclusive bounds. |
| `filters.columns` | Null for all columns; otherwise `[bulk_name_or_null,…]`, aligned with `column_ids`. |
| `filters.column_ids` | Null for all columns; otherwise `[unsigned_column_id,…]`, containing persisted stable IDs in projection order. |
| `filters.no_before` | Boolean; false by default. |
| `filters.chunks` | Boolean; false by default. |
| `filters.channels` | Sorted array of distinct channel names, or null with no channel filter. |
| `lost_reason` | Null for a live slot; `retention_limit` or `schema_filter` for a persisted loss. |
| `owner` | Bulk user name, shown to that user and to MANAGES USERS; null otherwise or for a slot without a recorded owner. |
| `partitions` | Array after `owner` containing one `{partition, acked, attached, peer, last_ack_ms}` map per partition. The slot's top-level `acked` is the lowest partition position. Each holder's peer address and ACK age come from live state. |

Area arrays contain `2*d` values: `[x0,y0,x1,y1]` in 2D and `[x0,y0,z0,x1,y1,z1]` in 3D, and clients do not hard-code four entries.
A rename changes only the display name; a dropped ID retains its position with a null display name.
Persisted IDs determine WATCH and IF NOT EXISTS identity, rather than names that can change.
Checked slot records use format 4, with table dimensionality and header flags for the filter format, counted areas and partitions. The partition format is owned by incompatibility bit `0x100`. See [Storage format](../storage-format/feed-slots.md#feed-slots-and-archives).
Their flags store loss, AREA, COLUMNS, NO BEFORE, CHUNKS, schema-filter loss and an owner; projection IDs retain declared order.
Header flag `0x8` adds the channel list to each slot, as specified in [Storage format](../storage-format/feed-slots.md#feed-slots-and-archives).
The filter-format flag never clears after filtering metadata was recorded.
The owner needs no feature bit; earlier development formats 1 to 3 are refused.
Schema replacement and startup compare every live projection ID before serving, persisting schema-filter loss for a missing ID.

A lost record without the schema-filter flag reports `retention_limit`.

`Column::id` is never reused; `RenameColumn` preserves it, while `DropColumn` removes the column from the live schema.
The listing captures slot filters and the live schema under one table lease so names cannot race a schema replacement.

ACK TIMEOUT requires a slot and a positive interval. Member watches require it and cap it at 2147483647 ms. Other slot watches omit it to disable this deadline.

The monotonic clock starts when the first unacknowledged change or chunks frame finishes writing; later mutations do not refresh it.
ACK removes covered timestamps, making the oldest remaining mutation the new deadline basis; partial writes never start the clock.
Expiry closes the owning connection with a best-effort TIMEOUT reason=ack_timeout and retains only safely published ACK state.
A partial frame, pinned TLS retry or blocked socket cannot delay closure or receive an injected mid-frame error.
All accepted TCP connections, including TLS, set keepalive with `--tcp-keepalive-ms` default 60000 as the idle probe interval.
Platform rounding and probe counts are documented; this OS probe interval is not a promise of an exact consumer-death detection time.

TAKEOVER serializes with old-claim ACK validation, revokes that claim, stops its reader/pump, and closes its connection with best-effort KILLED reason=slot_takeover.
It first checks and reserves every requested partition. The reservation blocks competing claims until the replacement attaches or the request fails.
It publishes only the last actually received and validated ACK, including a pending durable publication, before attaching the new owner.
It never automatically ACKs merely sent/delivered changes, chunks or progress; unacknowledged revisions remain replayable.
The replacement starts at the persisted ACK; crash before persistence can replay events, never lose acknowledged durable progress.
A claim generation fences late old ACKs. Valid claims can send and acknowledge concurrently when they hold disjoint partitions.
Lock ordering never waits for socket drainage or worker shutdown while holding table/catalog locks.
Concurrent ownership handoffs return SLOT_BUSY reason=takeover_pending rather than create a second owner.
An ordinary attach needs READ. Watching a slot another user owns additionally needs ADMIN on `*` for as long as the watch lasts.
Takeover of the same user's connection needs READ, and another user's connection additionally needs ADMIN on `*`, matching G2.
A slot without a recorded owner takes the user of its first authenticated attachment, saved before the watch starts. The slot record lock serializes owner binding and authorization against the recorded owner.

## Lineage and restoration (A9)

A new table has `parent_epoch=null` and `fork_revision=null`.
A restore from a known cut creates a new epoch and persists the immediate source epoch plus its completed cut revision.
Restoring a restored table records the immediate parent, not a misleading transitive ancestor; revisions preserve their numeric values across the fork.
Both fields are nullable manifest TLVs owned by a registered lineage incompatibility feature; checksum/size/type validation precedes publication.
Resync always carries both fields; unknown lineage supplies nulls, never a guessed relationship.
An equal parent epoch and consumer revision at or below the fork establishes compatible ancestry; a later revision or unrelated epoch requires rebuilding.
Continuation requires the necessary replay prefix to survive, or the consumer to be exactly at the fork.
Otherwise the lineage-bearing resync requires rebuilding; backups do not supply historical catch-up files.
Restore publishes a checked clock containing `fork_revision + 1` inside the guarded private copy, before making its new epoch visible.
The verified cut bounds every restored committed image, WAL record and saved slot; those committed revisions are never lowered.
An exhausted fork without a representable successor is refused before publication.

An area restore that discards chunk state requires resync even at the exact fork. For a complete restore, an initial exact-fork watch continues when the restored completed cut is proven and all ordinary replay/loss bounds hold.

The unchanged checked successor clock proves that no post-fork token was issued; retained feed or durable slot history can also prove the prefix.
After a crash or restart, the reopened feed starts its floor and watermark at the persisted clock ceiling minus one (`ChangeFeed::ResumeImpl`).
That ceiling advances in reservation batches whenever a revision is issued, so chunk files and retained tombstones never extend the floor below it.
An exact-fork request after a restart therefore continues only if no revision was issued since the restore; otherwise, without durable slot replay, it receives a lineage-bearing resync and rebuilds.

Source evidence: `backup_create.cpp` enumerates `L_*` chunk directories, copies checkpoint images/current WAL prefixes and saves slots at each proven cut.
It does not copy `.chunkdb.feed/`'s retained historical WAL/base files into the backup inventory (`feed_slot_records.hpp` names that directory).
`backup_restore.cpp` changes the slot epoch and advances every restored slot's written position to the backup cut.
`FeedSlots::Reader` in `feed_slots.cpp` rejects positions preceding the earliest retained slot; lineage metadata alone cannot replace omitted history.

## Explicit features, recovery and rollback (G7)

The [feature registry](../compatibility/incompatibility-bits.md) defines each bit and its owners. Fresh directories enable the [default features](../reference/tables/feature-activation.md). Existing directories keep their recorded bits. Online activation uses `ENABLE FEATURE 'name'` and requires ADMIN on `*`. Features cannot be disabled by removing the last object that uses them.

Enabling validates the complete directory/table target set before writing anything and excludes concurrent table creation/drop/publication.
A checked directory activation journal durably records target table identities and feature-bit unions before publishing any replacement manifest.
Every activation validates the complete table inventory; replay adds the bit only to its registered owners.
Recovery merges those bits into the validated manifests; it does not overwrite unrelated schema/options with stale whole-manifest images.
Recovery finishes that decision before serving requests; before the journal decision a failure leaves existing manifests unchanged.
After that decision an incomplete publication returns OUTCOME_UNKNOWN stage=feature_activation and fences serving until recovery completes.
Each manifest uses the established atomic checked publication and directory-sync rules; no unsynced shortcut or fallback is allowed.
The journal is cleared only after all affected manifests and directories are durable; replay is idempotent across every publication crash point.

SHOW STATUS requires MONITOR or ADMIN on `*`. Its [reply](../reference/tables/table-statements.md#returns) reports the directory and table feature masks, fences and `activation_pending` under a protected snapshot. Manifest masks occupy unsigned 32-bit fields.

`chunkdb_verify --data-dir PATH --features` reads the registry, manifests and activation journal without changing them. Unknown incompatibility bits reject every open. Unknown read-only-compatible bits allow only read-only opens. Unknown compatible bits are preserved.

## Session and lineage handoffs

The effective timeout and each applied option appear in `options`. See [Transport and greeting](../protocol/transport-and-greeting.md) for negotiation and [Restore and resume](../compatibility/restore-and-resume.md) for continuation across a fork.

## Invariants and verification plan

- Framing: lexical occurrence count alone determines consumption; bounded drains return one reply and never consume a pipelined request as payload.
- Positions: published frontier never crosses an active producer, and a slot's sent/ACK frontier never crosses unsent relevant changes or durable progress.
- Reads: schema, values and version agree on one read boundary; no allocation revision is presented as a committed version.
- Ownership: one live claim per slot partition. Stale claim ACKs are fenced, timeout ignores progress, and takeover preserves already persisted ACKs.
- Formats: new bits are declared before dependent bytes are visible, feature activation recovers wholly, and backup lineage describes its actual cut.
- Extension: unknown kinds/keys/trailing fields survive in all three decoders without consuming replies or corrupting known typed columns.

Tests cover repeated/gapped/quoted/malformed parameters and over-bound drains; signed/bignum boundaries and exact JS/CLI output, including both inclusive JSON cutoff boundaries and their immediate neighbors; all error classes/unknown metadata.
They cover every read composition/null case, paused producers/frontier gaps, longer envelopes, unknown types/kinds, quiet and filtered progress, partial socket writes and ACK ceilings.
Slot tests cover restart/filter mismatch/drop, oldest-change timeout, racing takeover/ACK/disconnect, keepalive options and preservation of persisted ACKs.
Format/crash tests cover activation before/after each durable decision/publication, corrupt lineage/journals, restore cuts, repeated restores and retained/missing-history decisions.
Verifier tests reject feature ownership contradictions and damaged records without mutating data.
The implementation gate includes full ctest, MinGW, ASan, TSan, crash and stress jobs plus Go vet/race tests, JS build/tests, CLI tests and independent per-repository reviews.

Record the hardware, Linux version and benchmark command for measurements of both profiles.
Separate budgets measure unused sessions/watches, lexical framing, plain reads versus WITH clauses, ordered-frontier bookkeeping, expanded feed encoding/progress, filters and slot ownership.
Any per-commit metadata cost is measured separately rather than hidden in an aggregate; feature-off paths keep their existing encoding/locking/worker paths.
Pass criterion: no relaxed scenario has paired median below −5% with its 95% interval entirely below −5%.
