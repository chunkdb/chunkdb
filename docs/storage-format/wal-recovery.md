# Live-WAL recovery

A marked standalone synced writer first repairs native WALs from its [shared durability log](shared-durability-log.md).

A writer replays a valid image, or an empty state when none exists, followed by committed frames from its live WAL.
A failed header is recoverable only with the interrupted-creation shape: an expected header prefix followed by zero bytes.
Feature-byte differences are ignored.
Incomplete CRC bytes are allowed after the first `44 + 8 * dims` header bytes, everything before the checksum, match.

Other invalid headers are damage; interrupted creation contributes no frames and can be removed.
A trailing incomplete or bad-checksum frame can be discarded if it has the shape of an interrupted append.
Ordinary replay treats an incomplete TLV header at the end as a crash tail. Binary TLV values can themselves contain checksum-valid frame headers.
For an incomplete TLV header, group discovery can establish a separate boundary from a complete TLV prefix and the original header CRC under the corrected length, followed by a checked header at the resulting frame end. This check uses the earlier header's extent even if its body CRC fails.
If that check cannot establish a boundary, a later frame with a complete extent and both CRCs makes the suffix ambiguous and discovery refuses it, even inside bytes claimed by a binary TLV. Only one to three surviving header CRC bytes at EOF that match the checksum under the declared TLV length establish an interrupted append despite such a candidate. A failed header CRC refuses discovery whenever a checksum-valid header follows.
With a checked header and an incomplete body or failed body CRC, the WAL record extents and original body CRC can establish a different frame end. If that check fails, discovery searches the disputed body for complete checked frames and checks for later headers beyond the declared extent if it fits. Record and inline value lengths are unchecked, so a complete checked frame anywhere in the disputed body refuses discovery, including one inside a VAR_PUT value.
When the checked header and full body are present and one to three trailer bytes remain at EOF, discovery can classify the frame as an interrupted append. It validates the TLVs and records and requires every surviving trailer byte to match the computed body checksum. An embedded frame in a SPAN can therefore coexist with a torn trailer.
Each group discovery scan for later framing limits additional candidate reads to the size of the searched suffix. Checking alternate TLV boundaries also limits cumulative checksum work to the size of the buffered window. Discovery stops if either budget is exhausted.
Internal GROUP observation proofs check the required live peers and their certified boundaries under one owner before admitting the observation. Serving replay refuses GROUP frames. See [Observation proofs](commit-group-owner.md#observation-proofs).
A checksum-valid malformed frame or evidence of later framing is damage and is not repaired.
Accepted frames are atomic even when their bodies are large; a discarded frame contributes no records.

Repair truncates to the accepted boundary and syncs it; when backup hard links pin the inode, destructive truncation uses a synced replacement inode.
Archived WALs are closed segments and require complete valid framing throughout; the live trailing-append policy does not apply to them.
Persisted revisions survive eviction and restart. A never-written coordinate gets a revision on its first committed write. An empty coordinate with a retained tombstone keeps the tombstone's revision.
The store clock durably reserves ranges of 1,048,576 tokens in relaxed mode when a range of that size fits. In synced modes and near exhaustion it reserves 65,536 at a time. It advances past any recovered revision at or above its ceiling.
The server makes the first reservation for a writable local relaxed table before publishing the odd snapshot recovery session when its existing ceiling has no tokens left at the opening floor and another range fits.
When the remaining tokens equal half the size of the next reservation, a separate thread writes the next ceiling with the same syncs. Writers below the ceiling can continue issuing tokens from the current range.
A writer that reaches the ceiling waits until a durable range has a token it can use.
If an extension stops before publishing a durable ceiling, a writer at the ceiling can write a fresh record while the store is still writable.
A failed sync of the live directory leaves the old in-memory ceiling in force and fences the table until recovery.
A crash during an extension leaves the previous or the new ceiling, both above every issued token. Restart starts at the recorded ceiling and can skip unused tokens.
When no further range fits below 2^64, every later write is refused with `chunk version clock exhausted` and the clock never wraps.
