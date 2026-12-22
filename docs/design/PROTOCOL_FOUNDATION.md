# Reply shapes and extension rules

The server implements everything on this page. It explains why requests and replies have their shape, and how they can grow. The [protocol reference](../PROTOCOL.md) lists every field.

## Growth without a version

No version string selects a shape. A later server can add to a reply, and an older client must still read it:

- Arrays and pushes can get elements at the end. A client reads the elements it knows and ignores the rest.
- Maps can get keys. A client ignores the keys it does not know.
- A client decodes an unknown push completely and drops it. It does not count as delivered and is not a reply.
- Rows have at least the described columns. More values can follow.
- An unknown column type is returned as raw bytes for that column only.
- An ordinary reply changes its shape only after a clause or a HELLO option asks for it.

An integer outside the signed 64-bit range is sent as a RESP3 big number. The CLI prints integers beyond 2^53 - 1 as strings in JSON.

## HELLO

HELLO negotiates by name. `features` lists what the server can do, and `limits` its effective bounds. A client checks for the name of a feature, not for a version.

- Known options are `client_name`, `statement_timeout_ms`, `default_tag` and `block_value_lookup`. The reply repeats in `options` what is in effect.
- An unknown option is not an error. It appears in `not_applied` with `reason=unknown_option`, so a newer client can log in to an older server.
- `default_tag` appears in `not_applied` with `reason=feature_disabled` when the directory lacks `write_tags`.
- A bad value of a known option is `INVALID_ARGUMENT reason=option_value`, and a repeated name `reason=duplicate_option`. Neither counts as a failed login.
- Before login, HELLO takes at most 12 parameters.

## Framing that does not depend on the grammar

The server must know how many parameter frames follow a line, also when it cannot parse the line. One lexical pass counts each `$` with digits outside quotes.

- The count of occurrences gives the number of frames. The highest index does not.
- `bad $1 $1` is followed by two frames, and `bad $3` by one. A quoted `'$9'` has none.
- An unterminated quote hides the rest of the line.
- In a valid statement each index appears once, from 1 without a gap. Frame n is parameter `$n`.

A refused statement's frames are read and dropped, up to `--max-unparsed-parameter-bytes` in total, and the client gets one error. The next request then starts at the right byte.
A frame above its own limit closes the connection with `PROTOCOL`. See [connection-closing replies](../protocol/connection-closing-replies.md).

## Errors

An error is `-ERR CODE key=value ... text`. Clients decide by the code and the keys, never by the text. An unknown code is fatal.

| Class | Codes | CLI exit |
| --- | --- | --- |
| `reread` | VERSION_MISMATCH, CONDITION_FAILED, SCHEMA_MISMATCH | 2 |
| `rerun` | CONFLICT | 3 |
| `backoff` | BUSY, DISK_FULL, RATE_LIMITED | 4 |
| `unknown_outcome` | OUTCOME_UNKNOWN | 5 |
| `fatal` | All others | 1 |

`CANCELLED` and `TIMEOUT` of a statement mean that it did not apply. After its decision a statement returns its real outcome. A connection lost after a write was sent proves nothing about the write.

## Positions

- A chunk's version is the revision of the commit that wrote it. An ordinary table can report a higher [name floor](../protocol/read-metadata.md) after a rename, swap or restore.
- `revision` in DESCRIBE is the completed frontier. Every commit at or below it is finished. It is never the highest number that a writer has reserved.
- The server reads the clock before it reads the writers' bounds, so an unfinished commit always holds the frontier back.
- DESCRIBE returns null for `revision` on a read-only server and for a fenced table.
- A version is null when the server keeps none, for example for a chunk that was never written or whose deletion COMPACT TOMBSTONES forgot.

## Pushes and acknowledgements

Every push starts with its kind. The `schema` push holds its map as a second element, because a bare map would look like a reply.

- A `change`, `chunks` or `progress` push can be acknowledged once its last byte was sent.
- `schema`, `resync` and unknown pushes do not move a position.
- `progress` never passes a change that the watch must still get, and for a slot never the durable frontier.
- ACK only moves forward. It is bounded by what was sent to this watch.
- ACK TIMEOUT counts from the oldest change that was sent and not acknowledged. `progress` neither starts nor extends it.

TAKEOVER first reserves the partitions, then saves the last ACK that the old watch sent, then ends that watch. A change that was only sent is delivered again. A late ACK of the old watch is ignored.
A slot stores its filters. A WATCH that repeats them must match them exactly, or it gets `INVALID_ARGUMENT reason=slot_filters`. Column filters are stored by column ID, so RENAME COLUMN keeps them, and dropping such a column loses the slot with `schema_filter`.

## Lineage

A restored or promoted table has a new epoch, and records its parent epoch and the revision of the cut.
A consumer of the parent can continue only when it is exactly at that revision and the server can prove that no later revision was issued. Otherwise it gets `resync` with both values and rebuilds.
A backup has no feed history, and a restore moves each slot to the cut. Lineage alone cannot replace missing history.

## Feature activation

ENABLE FEATURE records its targets in a synced journal before it changes a manifest. Recovery finishes the journal before the server serves. A failure after the journal is `OUTCOME_UNKNOWN stage=feature_activation`.
Replay adds only the feature bits to the current manifests. It never writes an old copy of a manifest back. A feature cannot be disabled.
