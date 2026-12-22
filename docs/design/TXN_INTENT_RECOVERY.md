# Transaction intent recovery admission

The server applies this rule whenever recovery, a feed or `chunkdb_verify` reads a [transaction intent](../storage-format/transaction-intents.md#table-intents).

Recovery admits a nonzero unsigned 32-bit count by the dimensional entry width and exact measured record extent, independently of current statement limits.
The encoder retains explicit write-admission limits.
The caller supplies its independently expected table identity and dimension count.
The fixed header, expected dimensions and identity, revision and checked count arithmetic are admitted before any complete-record allocation.
A first seekable-stream pass checks every ordered coordinate and the complete CRC using constant-sized scratch storage.
Only a completely admitted record permits allocating its exact measured byte buffer or owned member array.
The loader rewinds the same pinned native handle, reads the exact record, and validates the bytes again before returning them.
Changed length, truncation, invalid ordering, checksum damage or conflicting header context refuses admission without publishing state.
The loader returns checked bytes, and read-only snapshot capture binds the expected store context in its reader callback.
Feed and conditional recovery forward their independently owned table context to that same admission path.
Offline verification uses the same loader.
Complete intent and WAL preflight still precedes every repair or unlink.
