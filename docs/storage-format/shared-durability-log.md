# Shared durability log

The table manifest incompat bit `0x10000` claims this log for its table epoch. The catalog admits marked primary tables under its exclusive writer lock. An explicitly prepared standalone store holds its own exclusive writer lock. Both the stored and requested writer modes must be synced (`fsync-wal` or `fsync-checkpoint`). New `fsync-wal` primary tables default to shared durability. Existing eligible tables can acquire the bit through feature activation. [Feature activation](../reference/tables/feature-activation.md)

An independent read-only catalog can read a live writer's stable native WALs. With the writer stopped, read-only open requires the matching clean-close certificate. A crashed writer's native files are reconciled on writer open. Offline `chunkdb_verify` checks the virtual WAL view without modifying the log or native files. Follower tables require native WAL durability.

The table-local `.chunkdb.durability/` directory contains `segment-` files named by a 16-digit lowercase hexadecimal number starting at `0000000000000001`. The initial segment and its directory are synced before publishing the manifest bit. The directory also admits the optional `settled` record and unpublished regular `settled.tmp.*` and `segment-<number>.tmp.*` files. A missing claimed directory or required segment, a linked segment or settled record, or an unexpected directory entry is damage. Each segment can reach the maximum signed stream offset. All integers are little-endian.

| Segment offset | Encoding | Value |
|---|---|---|
| 0 | 4 bytes | ASCII `CKDL` |
| 4 | u16 | Version 2 for growing segments, or version 3 for segments created with padding |
| 6 | u8 | Table dimensions |
| 7 | u8 | Zero |
| 8 | 16 bytes | Table epoch |
| 24 | u64 | Segment number, matching the filename |
| 32 | u32 | Zero |
| 36 | u32 | CRC32 over bytes 0 through 35 |

Zero or more consecutive groups follow the 40-byte segment header. An active version 3 segment may have an all-zero suffix through its physical end, up to a total file size of 64 MiB. The logical end is the byte after the last checked group, or byte 40 if it has no groups. Writers start the next group at that offset. A sealed segment ends physically at its logical end. The 24-byte group header contains the fields below.

| Group header offset | Encoding | Value |
|---|---|---|
| 0 | 4 bytes | ASCII `CKDG` |
| 4 | u64 | Group header offset from the beginning of the segment |
| 12 | u64 | Number of record bytes in the group |
| 20 | u32 | CRC32 over bytes 0 through 19 of the group header |

The record bytes contain one or more consecutive records.

| Record offset | Encoding | Value |
|---|---|---|
| 0 | 4 bytes | ASCII `CKDR` |
| 4 | i64, i64, i64 | Regular chunk x, y and z. In 2D, z is zero. |
| 28 | u64 | Byte boundary from the beginning of the native WAL. Zero means the first frame starts immediately after the native header. |
| 36 | u32 | Payload size, at most 256 MiB |
| 40 | u32 | CRC32 over bytes 0 through 39 of the record |
| 44 | payload size bytes | One complete ordinary [WAL frame](wal-frames.md) with flag `0x2`, when the size is positive |

The 20-byte group footer begins immediately after the record bytes.

| Group footer offset | Encoding | Value |
|---|---|---|
| 0 | 4 bytes | ASCII `CKDE` |
| 4 | u64 | Group header offset from the beginning of the segment |
| 12 | u32 | CRC32 over the complete group header and all its record bytes |
| 16 | u32 | CRC32 over bytes 0 through 15 of the group footer |

A record with zero payload size and zero boundary covers every preceding record for its coordinate through the latest preceding shared revision. A checkpoint first syncs the native WAL and its required directories, then syncs the coverage record before replacing the replay base or removing the WAL. A checkpoint must sync the WAL removal before the next WAL can reuse those offsets. Failure after removal and before that sync fences the writer. After a restart or feature activation, the writer syncs each existing chunk directory before opening the first WAL there for append. This prevents an old WAL from reappearing after its offsets are reused.

Startup checks complete groups in segment order. At an unchecked active-segment boundary, a permitted all-zero suffix is unused space and is normally kept. If the remaining bytes contain a torn final group, writer recovery truncates the file at the preceding checked boundary and syncs it. This discards the whole group, including any later bytes of that group that survived, and releases its remaining reservation. Damage in the scanned part of a sealed segment, a damaged group followed by another checked group boundary, or an invalid record inside a checksum-valid group refuses recovery. The search for a later boundary starts after the damaged group's footer if its header and footer both check, or after the failed group's first byte otherwise. Writer recovery syncs the accepted active segment prefix before allowing further appends when it scanned new groups or trimmed the tail. Offline verification leaves the file intact and reports a torn final group separately from a healthy zero suffix.

For each native WAL, recovery merges uncovered redo at the logged offsets and validates the resulting frame boundaries. A different intact frame at that offset is damage. A missing or interrupted header can be reconstructed when the first redo has no preceding data frame. Retained native-only frames are synced before further appends or use a previously synced rollback boundary. A complete native frame with flag `0x2` requires checked redo when its revision is above both checkpoint coverage and the applicable settled frontier. Writer recovery uses the settled frontier. Offline verification uses it when the cut has retired an earlier segment. An unmatched marked tail beyond those bounds is discarded. Pending conditional and transaction rollback intents bound the native prefix and retain responsibility for their rejected suffixes.

A failed writeback can leave byte-identical frames readable in cache. Writer recovery rewrites every uncovered frame and the header when redo starts at the first frame. For a single-link WAL it writes the ranges in place, keeping the sync descriptor open across the writes. For a missing or multiply linked WAL it streams a synced replacement, preserving any pinned inode. Recovery syncs the file and required directories before advancing the settled prefix. Offline verification reports only differences that require repair and leaves both files unchanged.

## Settled prefix and segment rotation

The optional `.chunkdb.durability/settled` record is atomically replaced and synced with its directory. Without the record, segment 1 is active and its 40-byte header is the cut, with revision zero. Version 1 records are 60 bytes and describe segment 1. Version 2 records are 76 bytes and explicitly name the active segment. Writers use version 2 from the first rotation onward.

| Offset | Encoding | Value |
|---|---|---|
| 0 | 4 bytes | ASCII `CKDS` |
| 4 | u16 | Version 1 or 2 |
| 6 | u16 | Zero |
| 8 | 16 bytes | Table epoch |
| 24 | u64 | First required segment (1 in version 1) |
| 32 | u64 | Offset immediately after the settled groups in the first required segment |
| 40 | u64 | Inclusive table revision frontier through that cut |
| 48 | u64 | Zero for a recovery or retirement cut, or the expected even snapshot generation for a clean close |
| 56 | u64 in version 2 | Active segment. It equals the first required segment or its immediate successor. Version 1 implies segment 1. |
| 64 | u64 in version 2 | Exact byte length of the sealed segment, or zero if the active segment is also the first required segment |
| 56 (version 1), 72 (version 2) | u32 | CRC32 over all preceding bytes |

For tables without `max_disk_bytes`, preparation writes the version 3 header and actual zero bytes through the configured segment target, syncs the file, then publishes its name and syncs the directory. The writer target defaults to 16 MiB and accepts 1–64 MiB. The target is a writer setting and the reader's 64 MiB limit for padding is independent of it. A new target applies to subsequent reservations and to the logical rotation threshold on writer open. Quota-limited tables prepare new segments with a version 2 header only. Writer open with a quota trims any unused reservation. Trimming preserves the segment version. Materialized backup cuts start without padding and grow until rotation.

A checked empty first segment can complete a pending feature activation. If feature activation fails and confirms that its decision is absent, it discards its empty preparations. Exclusive writer open on an unmarked table removes leftover initial-segment preparation after catalog recovery has completed any pending decision. It validates the identity, format and empty contents of a final-name segment before removal. It removes regular initial-segment temporaries, syncs the log directory, then removes that directory and syncs the table directory.

The maintenance worker checks the logical rotation target after complete groups. A table that reaches its sampled `max_disk_bytes` also requests rotation of a nonempty segment. Successor and cut publication can use filesystem space while the table refuses user writes. The active segment can grow past the target while maintenance runs or an earlier segment awaits retirement. Writers and WAL barriers can use the current segment while maintenance writes and syncs the private successor. If writing padding or finishing the padded private file reports `ENOSPC` or filesystem quota exhaustion (`EDQUOT` on POSIX), rotation discards that attempt and tries a synced version 2 header-only successor. Publication reacquires the WAL barrier lock, waits for the current group leader and rechecks the active segment. It publishes the successor and syncs its directory, truncates and syncs any unused padding on the old segment, then replaces and syncs `settled` with the new active number, sealed length and previous cut. Padding can remain on the old segment when a writer reopens with a lower target than it used to prepare the segment. The next segment takes appends after both publications succeed. If rotation fails before the successor can be visible, appends continue on the current segment and maintenance retries. A failure once the successor may be visible fences the writer. Recovery requires every segment from the first required through the active number and checks the sealed file's length. When no sealed segment is required, recovery accepts a checked immediate successor with only a header or a version 3 header and permitted zero padding. Writer recovery removes that unpublished successor and abandoned segment temporary files and syncs the log directory before appending.

After rotation, maintenance waits for producers through its sampled revision and completes the native WAL barrier, including WAL generations replaced by durable checkpoints and their directory entries. The new cut starts at the successor's header and certifies native marked frames through the sampled revision. The successor can already hold redo for revisions within that frontier. Maintenance syncs the replacement cut before unlinking earlier segments and syncs the log directory after unlinking. Segment files below the cut may survive an interruption and are ignored for redo. A healthy writer retries failed retirement work in maintenance even when the table is idle. Once the cut is durable, it can retry unlinking without another native barrier. A later writer open can also reclaim these files. Explicit `FLUSH WAL` completes its native barrier independently of physical log deletion.

Writer recovery checks the cut against the segment header or the last group's envelope at that cut. It scans groups after the cut and recognizes settled marked native frames by revision. After making the accepted WAL prefixes durable and resolving native intents, recovery publishes a cut at the active segment's logical end. Clean shutdown can record the same cut with the expected even snapshot generation, which is published last. A record naming an odd generation is refused. When the cut covers the only required segment through its logical end, the remaining bytes are empty or permitted zero padding, and the certified generation matches the previous writer's durable snapshot generation, the writer keeps that record and skips shared native-WAL reconciliation. Ordinary coordinate admission still runs. Otherwise recovery inspects native WALs for tentative tails even when the shared-log suffix is empty. Offline verification scans all groups in the required segments and admits certified native revisions from retired segments. It can report repairable redo that the writer skips before its settled cut.

A log can mix segment versions 2 and 3. Other segment versions are refused. A materialized directory backup uses a version 2 segment.

## Offline settlement

`chunkdb_admin quarantine` removes one chunk's native files, so no redo for them may stay. Under the exclusive writer lock it first runs writer recovery of the log, which brings every native WAL up to the accepted groups. A damaged WAL without uncovered redo, or one whose last frame is incomplete or damaged, stays as it is for the writer start, and quarantine refuses a chunk whose uncovered redo cannot be applied. Before it removes the files, it publishes a cut at the active segment's logical end, with the last revision `chunkdb.version` covers and snapshot generation zero. A certified clean close keeps its revision and generation. If the segment holds groups, it then publishes a header-only successor and a cut at that successor's header, and unlinks the earlier segments. Each step leaves a state that writer recovery accepts.

## Materialized backup cut

After the cut's producers finish, BACKUP TO pins the native files, copies them through the cut and syncs the copies and their directories. It then installs two checked log files in the table inventory. The segment contains only its version 2 header. The version 2 settled record for a nonzero revision names segment 2 as both the first required and active segment, with offset 40, the backup cut revision, snapshot generation 2 and a zero sealed length. This uses the retired-prefix proof for marked WAL frames at or below the cut. At revision zero the backup uses segment 1 and the version 1 settled record because the cut contains no marked frames. Validation requires the settled record to match the backup epoch, cut and nonzero even snapshot generation.

Restore writes the segment header and settled record with the new epoch after rewriting the native WALs and before publishing the new manifest. The restored table can append to the empty segment, and verification continues to admit the materialized prefix after later clean closes.

BACKUP STREAM instead writes the same pinned cut in [native WAL form](backup-stream-file.md).

A WAL archive restore appends archived frames, marked or not, to the native WALs of the copy. It then writes both log files for the final cut, because the settled record of the backup covers only the frames through the backup cut. If the log was activated after the catalog seal of the restore, the first marked frame adds the feature to the restored manifest.

## Native WAL conversion

A conversion ends the [WAL archive](../durability/wal-archive.md) chain of the directory, because no archive gets the segments that it seals. It also writes the segments that a feed slot retains again under the same names, and the old archive has other bytes for them. So archive into a new directory after a conversion, and with `--archive-command` into a new destination. A pass that finds the old bytes in `--archive-dir` publishes no seal and reports this in `archive.error`. In that case start once without archiving first.

The offline [replication genesis tool](../reference/server/replication-group.md#bootstrap-a-group) holds the exclusive catalog writer lock and serving lease. It opens each marked table as a writer, recovers its log, completes a native WAL barrier, and checkpoints the live chunks with their ordinary durability and archive rules. It completes a second native barrier and clears the shared-log bit from retained WAL headers and frame flags, recomputing each changed header checksum. It syncs the rewritten archives and closes the table with a durable even snapshot generation. Before a decision is published, any partial work leaves the original manifest and a usable shared log. A converted archive is also readable with that manifest.

The file `chunkdb.native-wal.pending` contains the ordinary serialized table manifest with only `shared_durability_log` cleared. The table manifest checksum, epoch, options and ownership bind the decision to that table. The tool syncs the decision and table directory before replacing the live manifest. A restart validates the decision against the current manifest with the bit cleared, so either surviving live manifest can resume. The tool syncs the live manifest and table directory before removing any shared-log file. It syncs the log directory after removing its files, removes the directory and syncs the table directory, then removes the decision and syncs the table directory again. Ordinary table opening and genesis hashing refuse a pending conversion. Rerun the conversion command to finish it. A start with [`--replication-create`](../reference/server/replication-group.md#create-a-group) converts the tables too, once the directory is closed to standalone servers, and the same command finishes it.
