# Revision and snapshot bookkeeping

| File | Exact 16-byte encoding |
|---|---|
| `.chunkdb.initialized` | `CKID`, value `1:u64`, CRC32 over the first 12 bytes |
| `chunkdb.version` | `CKVR`, nonzero exclusive reserved ceiling `u64`, CRC32 over the first 12 bytes |
| `chunkdb.snapshot` | `CKSG`, generation `u64`, CRC32 over the first 12 bytes |
| `chunkdb.feed-recovery` (optional) | `CKVR`, nonzero exclusive ceiling of potentially lost live revisions `u64`, CRC32 over the first 12 bytes |

Clock reservations sync their complete record and directory entry before tokens are issued; first initialization publishes the clock before the initialized marker.
The next writer records the prior version ceiling in `chunkdb.feed-recovery` when it recovers an unclosed session of a `relaxed` primary, even if that writer is multi-process and serves no watches. Every later writer honors the record in any durability mode. A change from `relaxed` to a synced mode that finds unsynced writes saves the ceiling before the new mode becomes durable. An untouched restored fork keeps its proven cut until a writer reserves a revision range. The server reserves one when it opens a `relaxed` table. A close that may leave unsynced or unflushed changes also preserves the ceiling before publishing an even snapshot record. The optional record retains the highest such ceiling across later opens, including clean opens with no intervening writes. Ordinary and replication watches require `resync` for explicit resumes below it. This check consumes no revision, and an ordinary clean close establishes no new recovery boundary. Backups and archive seals omit the record. If the completed position is still below it, they first reserve one revision so that no lost write can hold their cut. At clock exhaustion no revision is left, and the restored table marks its lineage as ineligible for parent resumes.
The record also proves that revisions below its ceiling were reserved. A writer refuses a missing clock beside it or a clock below it, and refuses a damaged record. `chunkdb_verify` reports each of these as an error.
A valid initialized marker with missing, unreadable, or malformed clock is damage and refuses writer opening.
Offline, `chunkdb_admin rebuild-version-clock` replaces a missing or malformed clock and marker above every revision on disk; see [Rebuild a lost version clock](../REBUILD_VERSION_CLOCK.md).
With both records missing, chunk artifacts, a live recovery record or a capped or unavailable startup inventory prevent writer opening before it publishes any recovery records. `chunkdb_verify` uses the same bounded inventory to report an error in those cases.
Manifest-only and empty initialization remain valid; read-only inspection can still read retained committed versions without creating these records.

The checked snapshot record is a writer-session crash fence; a missing record is implicit stable zero.
A writer durably advances it to a new odd session before recovery and leaves it odd while open.
After coherent shutdown it syncs a new even close record and its directory entry.
Malformed checked records refuse opening; recovery advances the session instead of resetting it.

For a live writer, `chunkdb.snapshot.live` contains 32 bytes: `CKSL`, format `1:u32`, session `u64`, CRC32 over the first 16 bytes, zero `u32`, and an aligned native little-endian `u64` counter at offset 24.
The header is immutable during a session; the counter is outside its CRC.
Writer startup replaces this volatile file once; artifact guards update only its shared mapped counter, without file sync or rename.
Bit 0 is odd while publishing, bit 1 records a failed epoch, bits 2–17 count active guards, and bits 18–63 count completed epochs.
The last successful guard publishes a new even counter synchronously; failed epochs remain odd until recovery.
Lock-free aligned 64-bit mapped atomics are required; unsupported platforms are refused.

The optional `chunkdb.snapshot.changes` file accelerates read-only coordinate-index refresh without changing the durable storage format.
Its 32-byte header is `CKSC`, format `1:u32`, writer session `u64`, CRC32 over the first 16 bytes, zero `u32`, and an aligned native little-endian `u64` append cursor at offset 24.
The header is followed by 4096 ring entries, each containing four aligned native little-endian 64-bit words: signed chunk x, y, z and a kind (`1` for a coordinate, `0` for table-wide invalidation).
Writers serialize appends inside their odd snapshot bracket before changing artifacts; entries and cursor use mapped atomics, and the last guard's even publication orders their visibility with the artifacts.
The file is replaced at writer startup, is never a durable authority and is omitted from backups.
Readers require the same writer session, a retained interval of at most 4096 entries containing no invalidation, and equal-even observations around collection and publication; otherwise they perform full artifact admission.
An absent file means full admission, while a malformed present file fails validation.

A writer first takes an exclusive lock on `.chunkdb.lock/snapshot.owner`, which readers never open, so a second writer is refused.
It then tests `.chunkdb.lock/snapshot.writer` with a shared lock, refusing an exclusive holder, and waits for its exclusive lock, which it holds through shutdown.
Readers probe that file with a shared lock they drop at once, so a probe delays a starting writer; a writer still waiting after 5 seconds fails with an error naming a reader that holds its probe.
Read-only snapshots accept a live session only while this ownership exists and its checked live header matches.
They require equal session and even counter observations around the complete artifact collection; a restarted writer cannot reuse the previous session.
A read-only store keeps a loaded chunk while a later stable observation equals the one it was read at, and loads it again otherwise.
A dead writer's odd crash fence refuses read-only opening and reads while no writer holds the lease, even if cached mapped counter bytes are even.
A restarting writer takes the lease before it replaces `chunkdb.snapshot.live`; until then a reader can accept the dead session when its mapped counter is even, and reads the files as that writer left them.
Rollback intents bound readable WAL prefixes; exhausted concurrent-snapshot retries fail without modifying files.
Only volatile live metadata is rebuilt after a crash; actual data and WAL validation and durability are unchanged.
Closed tables keep the checked CKSG encoding.
