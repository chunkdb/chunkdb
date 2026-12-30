# Transport and greeting

TCP uses `chunk://`; TLS uses `chunks://` with certificate validation in the client.
Lines end with LF or CRLF; a line cut off at end of stream is never executed.
The terminator counts toward `--max-line-bytes` (65536 by default). An overlong request line receives `PROTOCOL reason=request_line_limit` and closes the connection.
Before authentication, request lines and parameter header lines take at most 8192 bytes or `--max-line-bytes`, whichever is smaller. The same bound applies to the `client_name` payload. An overlong `client_name` payload receives `INVALID_ARGUMENT reason=option_value` when the server can drain it.
Binary parameter frames do not count toward that line limit.
A PROXY protocol v2 header and the TLS handshake each have their own `--client-io-timeout-ms`, in that order, before the HELLO deadline starts.
For the PROXY header and the TLS handshake, the server checks the phase deadline before processing its bytes, including the last bytes needed to finish the phase; the greeting deadline is checked after the bytes that arrived are parsed.

Until authentication succeeds, HELLO, AUTH and all their parameter frames must arrive within `--client-io-timeout-ms` of that start. At that deadline an unfinished greeting receives `PROTOCOL reason=hello_timeout` if the server can reply. A shorter `--idle-connection-timeout-ms` can close an idle connection before HELLO without a reply.

After authentication, each request line must arrive within `--client-io-timeout-ms` of its first byte, each frame header within it of the end of the line or of the previous frame, and each frame body, kept or drained, within it of the end of its header. A stalled line closes the connection. A frame that misses its deadline receives `PROTOCOL reason=parameter_timeout` before the connection closes.
The server checks each line and frame deadline before consuming buffered or newly readable bytes.
The frame deadline restarts when the server grants input credit. If the wait reaches `--client-io-timeout-ms`, the server replies with `BUSY reason=input_budget` and closes the connection even if credit has since become available.
A member of a replication group holds logins and requests back while it switches to a copy of the leader's directory. HELLO 3 without a user, SHOW CONNECTIONS, CANCEL and KILL CONNECTION outside a transaction are answered meanwhile. A login, a request with parameters, or a control request inside a transaction that waits for `--client-io-timeout-ms` receives `BUSY reason=replication_install` and the connection closes. The statement timeout and CANCEL end the wait of a request with parameters before that with `TIMEOUT` or `CANCELLED` and `applied=false`, and the connection closes too, because its frames are unread. A request without parameters waits until its statement timeout, a CANCEL or a kill, and keeps its connection after the first two. After a login was held back, the rest of it has the whole `--client-io-timeout-ms` again.
Before authentication a request does not wait for input credit: each kept frame is charged the length its header gives when the header arrives, and a frame the server's login input credit cannot hold receives `BUSY reason=input_budget` and the connection closes.

The first line must be HELLO 3. The closing reasons for an unsupported version, an early statement or AUTH without a pending SCRAM exchange are listed under [Connection-closing replies](connection-closing-replies.md#connection-closing-replies).
`HELLO 3` alone is accepted only under `--auth none`; otherwise it receives AUTH_REQUIRED. Under `--auth none`, `HELLO 3 USER` receives INVALID_ARGUMENT.
An authenticated exchange uses these grammar forms:

```text
HELLO 3 USER <name> $1
AUTH $1
```

Parameter 1 carries the client-first SCRAM message in HELLO and the client-final message in AUTH.

Spaces and horizontal tabs can separate the tokens in HELLO and AUTH. The user name and its following parameter require a separator. The name `chunkdb.peer` belongs to the members of a [replication group](replication-group.md#peer-sessions), `chunkdb.cluster` to the [other groups of a cluster](cluster.md#between-groups), and neither to a user.
Terminal framing errors and handshake timeouts after a recognized login line are queued when [login auditing](../SERVER_FLAGS.md#logs) is enabled.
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
If the user is dropped or its login settings change while a login with a right proof runs, AUTH can receive `AUTH_FAILED reason=stale_login`, which does not count as a failed attempt. Send HELLO again.
At the user's connection limit, AUTH receives `RATE_LIMITED reason=max_connections retry_after_ms=...`.
The default limit is five failed HELLO or AUTH attempts per connection. The attempt that reaches `--auth-max-failures-per-connection` keeps its error code and message and closes with `reason=auth_failure_limit`. Use `login_reason` for the underlying diagnosis. A binding mismatch on that attempt sends `AUTH_FAILED reason=auth_failure_limit login_reason=channel_binding`.
A source address is an IPv4 address or an IPv6 /64.
By default, 5 failed credential or channel-binding proofs from one source address ban that address for 1 second. Configure these with `--auth-ban-failures` and `--auth-ban-ms`.
When a ban ends, the address's failures are reset, so it again has 5 failures before the next ban.
A banned address receives `RATE_LIMITED reason=auth_ban retry_after_ms=...` and its connection closes; the reply that starts a ban and replies during a ban are delayed by 50 ms.
A successful login from the address clears only the failures of its own user name; failures for other names, existing or not, stay counted.
A server without the users of its replication group [answers every failed login alike](replication-group.md#logins-before-the-first-copy), and bans no address for it.
An address tracks failures separately for at most 8 names at a time; failures for further names are cleared by no login.

A second HELLO receives PROTOCOL. A complete second HELLO leaves an authenticated connection open.

| HELLO map key | Value |
|---|---|
| `protocol` | Integer 3. |
| `server_version` | Bulk version string. |
| `max_line_bytes` | Configured request-line limit. |
| `max_parameters` | 65535. |
| `max_area_chunks` | Configured requested cells per area or page; default 4096. |
| `max_response_bytes` | Configured reply byte limit for GET AREA, all GET BLOCKS forms, AGGREGATE, area writes, SET CHUNKS and replies with RETURNING rows. Default 67108864. |
| `max_scan_limit` | 1024. |
| `server_signature` | Bulk SCRAM `v=<signature>`, or null without authentication. |
| `connection_id` | Nonzero unsigned process-local connection identifier. |
| `features` | Array of supported protocol capability names. |
| `options` | Map of applied options and effective values. |
| `not_applied` | Map of requested option names to maps containing `reason`. |
| `idle_timeout_ms` | Configured idle timeout in milliseconds. |
| `limits` | Map of area, transaction, watch, returning, expression, message and request ID bounds. |
| `replication` | Map holding the local `role` and Boolean `read_only`. Managed directories also include `group` with the [replication group status](replication-group.md). |
| `cluster` | Only on a member of a cluster. The [cluster and the group that has its maps](cluster.md#hello). |

The `limits` map encodes `max_area_chunks`, `max_area_response_bytes`, `txn_max_written_chunks`, `txn_max_read_chunks`, `max_watches`, `max_returning_rows` (65536), `max_expression_nodes` (256), `max_message_bytes` (16384), `request_id_window_ms`, and `request_id_max_bytes`, in that order. The last two bound how long and in how many bytes the results of [request IDs](request-ids.md) stay known.

An authenticated connection waiting for its next request closes at `idle_timeout_ms`. An open transaction can expire separately under its own duration limit.

Append `WITH client_name='name',statement_timeout_ms=0` to HELLO to request session options.
Keys are case-insensitive. Duplicates and invalid known values receive INVALID_ARGUMENT with `option` and `reason=duplicate_option` or `reason=option_value`, respectively, without counting as authentication failures.
`client_name` accepts quoted UTF-8 text or a UTF-8 parameter. An empty name is valid.
`statement_timeout_ms` accepts an unsigned integer from zero through 86400000, including an eight-byte little-endian parameter.

`default_tag` accepts a text literal, a hex byte literal or a binary parameter of up to 256 bytes. A directory without `write_tags` reports it in `not_applied` with `reason=feature_disabled`.

Unknown keys are accepted and reported with `reason=unknown_option`.
Before authentication HELLO takes at most 12 parameters; a HELLO with more receives PROTOCOL and closes without its frames being read.

Use `block_value_lookup=true` to opt into index-or-ALLOW-SCAN admission for larger rectangular GET BLOCKS filters on this connection. It takes a Boolean literal or a one-byte Boolean frame. When supplied, its applied Boolean value appears in `options`. When the option is omitted or false, a rectangle uses the coordinate scan path unless the request includes ALLOW SCAN. See [Rectangular block selections](../reference/chunks/chunk-statements.md#arguments).

Use `positions=true` to get a [position](read-positions.md) with each reply. It takes the same values as `block_value_lookup` and appears in `options` when supplied.

The effective statement timeout appears in `options`, including the server default when HELLO omits it.
Options become visible only after authentication succeeds.

[HELLO capabilities](hello-features.md) lists the advertised names. See also [write tags](write-tags.md) and [statement and reply deadlines](deadlines.md).
