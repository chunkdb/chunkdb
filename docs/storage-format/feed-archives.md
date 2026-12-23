# Feed archives

Checkpoint archives use `.chunkdb.feed/C_<cx>_<cy>.<first>.chk` for the hard-linked old base image, when one existed, and `C_<cx>_<cy>.<first>-<last>.wal` for a closed WAL range.
Three-dimensional archive stems include the z coordinate. The first and last revisions are nonzero decimal integers without leading zeroes, and the last is at least the first.
Startup, replay, retention, and verification use the same WAL filename grammar. They ignore `.wal` entries without a `C_` prefix and refuse malformed names with that prefix.
Each WAL range retains a checked `C_<coordinates>.<first>.base` descriptor with magic `CKFB`, format tag `2:u16`, dimensions `u8`, base kind `u8`, table epoch, active chunk coordinates, first revision, base revision, base time, base schema, image length, image SHA-256, and final CRC32.
Its base kind is 0 never written, 1 image, or 2 retained empty; the base revision is strictly below the first segment revision.
Image bases require matching complete image identity, byte length, and digest; nonimage bases have zero image fields.
The descriptor and any pinned image are durable before live prerequisites are removed.

The base and its directory are durable before publishing the new live image; archival WAL rename syncs both archive and live directories.
Recovery distinguishes an archived base from the newer live image and removes a live name aliasing an archived inode; independent overlapping live/archive ranges are damage.
Retention preserves segments needed by persisted active-slot positions and pinned readers, including pending bases for live WALs.
Active readers keep live rollover archival even if the last slot is dropped.
Multiple slot watches can share a reader's captured range. The decoded window is in memory, and a completed pass releases its file pin while that window is still available.

The [copy of a directory](../design/SYNCHRONOUS_WRITES.md#copying-the-directory) for another member of a replication group has the segments above the lowest copied position of a slot that is not lost, with their bases and the base of each live WAL. A backup has no feed archive.

Live-history readers capture completed byte boundaries and read only the prefix at or below the persisted frontier; a shortened accepted prefix is damage.
