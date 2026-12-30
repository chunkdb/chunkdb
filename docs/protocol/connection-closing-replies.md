# Connection-closing replies

A reply with a reason below is terminal. Requests pipelined behind it are not executed.
An ordinary error can use the same code and leave the connection usable, including PROTOCOL for a repeated HELLO on an authenticated session, BUSY with `reason=reply_budget`, and CANCELLED with `reason=cancelled`.

| Reason | Reply code | When the server closes |
| --- | --- | --- |
| `ack_timeout` | TIMEOUT | The oldest outstanding slot mutation reached its ACK deadline. |
| `aggregate_input_limit` | PROTOCOL | The request's planned retained and discard sizes exceed the entire applicable input credit pool. |
| `auth_ban` | RATE_LIMITED | The login source is banned. `retry_after_ms` gives the remaining delay. |
| `auth_failure_limit` | The code of the failed login attempt | A failed HELLO or AUTH reaches the connection's failure limit. `login_reason` gives the underlying error reason. |
| `auth_without_hello` | PROTOCOL | AUTH arrives without a pending SCRAM exchange. |
| `backup_stream_pipeline` | INVALID_ARGUMENT | BACKUP STREAM finds another request already buffered before it starts. |
| `closing_reply_budget` | BUSY | The listing reserve is full when sending a control reply that would already close the connection. |
| `connection_killed` | CANCELLED | A kill stopped the statement before its commit decision and a refusal could be sent. `applied=false`. |
| `handshake_limit` | BUSY | A plaintext connection exceeds the per-address limit for concurrent handshakes. |
| `hello_parameter_limit` | PROTOCOL | An initial HELLO names more than 12 parameters. |
| `hello_required` | PROTOCOL | A statement arrives before HELLO 3 or HELLO gives an unsupported version. |
| `hello_timeout` | PROTOCOL | The greeting is incomplete at the handshake deadline. The deadline stands still while a member of a replication group holds the login back. |
| `input_budget` | BUSY | Input credit is unavailable at login or is not granted by the wait deadline after login. |
| `parameter_frame_limit` | PROTOCOL | A declared parameter body length exceeds the bound for that frame. |
| `parameter_framing` | PROTOCOL | Parameter framing is invalid, or parameter bytes that would be discarded exceed the configured limit. |
| `parameter_timeout` | PROTOCOL | A parameter frame misses its input deadline after login. |
| `replication_install` | BUSY | A member of a replication group replaces its tables with a copy of the leader's directory, or waits to do so, and holds a login, a request with parameters, or a control request inside a transaction back past the wait deadline. It is not applied, and the login did not fail. |
| `request_line_budget` | BUSY | The shared data request-line pool cannot admit the line. |
| `request_line_limit` | PROTOCOL | A request line exceeds its byte limit. |
| `self_kill` | Successful KILL CONNECTION map | The session successfully killed itself. |
| `slot_takeover` | KILLED | Another connection took over the slot. |
| `slot_watch_failed` | INTERNAL, NO_TABLE, OUT_OF_RANGE, OUTCOME_UNKNOWN, SLOT_LOST | An open slot watch fails. `slot_reason` gives the known loss cause and `stage` gives the publication stage when applicable. |
| `statement_parameter_limit` | INVALID_ARGUMENT | The sum of declared parameter body lengths exceeds the statement's combined byte limit. |
| `user_dropped` | AUTH_REQUIRED | The session's authenticated user was dropped. This includes an open watch. |
| `watch_access_lost` | NO_TABLE, PERMISSION_DENIED | The open watch's authorization is revoked. |
| `watch_feed_failed` | INTERNAL | A table or catalog watch feed fails or stops, or the watched table leaves service for recovery, migration recovery, rename, swap, or promotion. |
| `watch_protocol` | PROTOCOL | An open watch receives invalid or disallowed input. |
| `watch_table_dropped` | NO_TABLE | The table of a non-slot watch was dropped. |

Transport failure, a deadline with no reply to write, and an asynchronous KILL can close a socket without a terminal reply. An already-started reply or stream can also be interrupted. A completed ordinary reply can precede an asynchronous KILL, including the reply of a statement that entered its commit decision.
