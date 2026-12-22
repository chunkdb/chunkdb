# Warm read path costs

This note describes what the server does today for `GET BLOCK x y FROM t`, `GET CHUNK cx cy FROM t` and `GET AREA x0 y0 TO x1 y1 FROM t` when every chunk is cached in a read-write server.
The connection has finished HELLO, has no open transaction, and the statement uses the default columns and no option.

## From bytes to a parsed statement

| Step | Work |
| --- | --- |
| Receive | One `recv` into a 4096-byte stack buffer, or one `SSL_read`. The bytes are appended to the connection's input buffer. |
| Line | The worker finds the newline and copies the line into a buffer that it reuses. A statement without `$n` needs no parameter decoder. |
| Credits | A worker that keeps a connection also keeps its line credit and its 65536-byte reply credit. New credit takes the pool's mutex. |
| Admission | With authentication, two atomic loads check the user and its rate. A user with a rate limit takes that user's mutex. |
| Statement | One allocation holds the statement control. Its state changes take its own mutex. |
| Parse | The line is parsed once. The first 12 tokens need no token storage on the heap. |
| Rights | A session remembers the last table it checked for READ. A read of the same table at the same user generation skips the grant lookup. |
| Table | The session reuses its last table handle. The lease is an atomic counter. |

## Storage

| Statement | Work on cached chunks |
| --- | --- |
| GET BLOCK | Two registry lookups, then the chunk's shared lock. Under the lock it tests presence and copies the packed values and any text or bytes. Fixed values are decoded after unlock. |
| GET CHUNK | Two registry lookups. Under the shared lock it copies the payload, presence and variable data. |
| GET AREA | One coordinate-index lookup for each requested cell, then two registry lookups and one state copy for each populated cell. An empty cell reads no file. |

No step reads a clock or a file. The [chunk registries](CHUNK_KEY_CACHE.md) describe the lookups and the chunk lock.
A read-only server also compares the snapshot generation and can reload a chunk that the writer changed. See [concurrency](CONCURRENCY.md).

## Reply

- A block row is measured, then written once into its final string.
- A chunk form is validated and measured by one plan. The encoder writes the form directly into the reply buffer.
- GET AREA plans each populated chunk once. It checks the response limit before it allocates the form, so a chunk that does not fit costs no body copy.
- A large reply keeps its forms and is sent in slices of 65536 bytes. The table lease and all chunk locks are released before the first byte is sent.
- The engine reads the clock at the start and the end of the statement and updates four relaxed counters.

[Request I/O](REQUEST_IO.md) covers sockets, dispatch and replies. [Request latency](REQUEST_LATENCY.md) shows how to time these stages.

Sources: [server connection](../../src/server_connection.cpp), [I/O owner](../../src/server_idle.cpp), [CQL execution](../../src/engine_cql.cpp), [block reads](../../src/block_ops.cpp), [area reads](../../src/world_read.cpp), [chunk forms](../../src/typed_chunk_form.cpp), [reply stream](../../src/reply_stream.cpp).
