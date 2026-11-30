# Live-WAL recovery

A writer replays a valid image, or an empty state when none exists, followed by committed frames from its live WAL.
A failed header is recoverable only with the interrupted-creation shape: an expected header prefix followed by zero bytes.
Feature-byte differences are ignored.
Incomplete CRC bytes are allowed after the first `44 + 8 * dims` header bytes, everything before the checksum, match.

Other invalid headers are damage; interrupted creation contributes no frames and can be removed.
A trailing incomplete or bad-checksum frame can be discarded if it has the shape of an interrupted append.
Ordinary replay treats an incomplete TLV header at the end as a crash tail. Binary TLV values can themselves contain checksum-valid frame headers.
For an incomplete TLV header, group discovery checks for a separate boundary by requiring a complete TLV prefix, the original header CRC under its corrected length, the body CRC and a checked header at the resulting frame end.
A checksum-valid malformed frame or evidence of later framing is damage and is not repaired.
Accepted frames are atomic even when their bodies are large; a discarded frame contributes no records.

Repair truncates to the accepted boundary and syncs it; when backup hard links pin the inode, destructive truncation uses a synced replacement inode.
Archived WALs are closed segments and require complete valid framing throughout; the live trailing-append policy does not apply to them.
Persisted revisions survive eviction and restart. A never-written coordinate gets a revision on its first committed write. An empty coordinate with a retained tombstone keeps the tombstone's revision.
The store clock reserves ranges of 65536 tokens durably before issuing tokens and advances past any recovered revision at or above its ceiling.
When half a range is left below the ceiling, a separate thread writes the next ceiling with the same syncs; writers below the ceiling do not wait for it, and no token of the new range is issued before its write completes.
A writer that reaches the ceiling waits until a durable range has a token it can use.
If an extension stops before publishing a durable ceiling, a writer at the ceiling can write a fresh record while the store is still writable.
A failed sync of the live directory leaves the old in-memory ceiling in force and fences the table until recovery.
A crash during an extension leaves the previous or the new ceiling, both above every issued token, so a restart skips at most one and a half ranges.
When no further range fits below 2^64, every later write is refused with `chunk version clock exhausted` and the clock never wraps.
