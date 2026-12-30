# Catalog revision

`data_dir/chunkdb.catalog` is a 56-byte record. See the [catalog revision design](../design/CATALOG_REVISION.md) for the publication rules.

| Order | Field |
|---|---|
| 1 | `CKCR` (4 bytes), format `1` (`u16`), flags (`u16`): bit 0 in progress, other bits zero |
| 2 | nonzero catalog epoch (16 bytes) |
| 3 | revision (`u64`) |
| 4 | startup digest (16 bytes), the first 16 bytes of SHA-256 over the concatenated ASCII strings `slot_areas`, `watch_channel`, and `catalog_complete_snapshot`, each without a terminator, then the defaults for `--feed-buffer-bytes` and `--slot-max-bytes` in that order (each a little-endian `u64`), then the wire-encoded user record maps WATCH CATALOG shows, in name order |
| 5 | reserved zero (`u32`) |
| 6 | CRC32 of all preceding bytes (`u32`) |

With `catalog_revision` enabled, a writer replaces the record atomically with file and directory sync.
A catalog statement marks the record before entering its decision and records its revision before publishing it.
A writer that cancels a marked statement before its decision clears the mark at the current revision once no other statements are running and no unread tables need the mark.
A start writes no record and advances past the stored revision if the record is marked or the startup digest differs.
A whole-catalog read advances again while the record is marked or still behind the startup revision.
A missing or unreadable record starts a new epoch at revision 0, written by the first mark or read.
`chunkdb_admin reset-password`, `chunkdb_admin set-administrator` and offline table restore into an existing directory mark a present record, so the next start takes a new revision.
Backups do not copy it, so a restored directory starts a new epoch.

## Applied catalog position

`data_dir/chunkdb.follow` is 36 bytes. Its integers are little endian.

| Offset | Field |
|---|---|
| 0 | `CKFP` (4 bytes) |
| 4 | Format `1` (`u16`) |
| 6 | Reserved zero (`u16`) |
| 8 | Nonzero upstream catalog epoch (16 bytes) |
| 24 | Upstream catalog revision (`u64`) |
| 32 | CRC32 of bytes 0–31 (`u32`) |

The exclusive writer creates or replaces this file atomically with file and directory sync after applying the event. An error after replacement invalidates the live position cache. On restart or cache invalidation, the exclusive writer syncs the parent directory on first reading a valid position before answering a query or skipping a duplicate. Missing means APPLY CATALOG has no upstream position. A malformed record fails APPLY CATALOG and position queries on the exclusive writer and is an error in `chunkdb_verify`. Backups leave it out.
