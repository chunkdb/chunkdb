# Applied catalog position

`data_dir/chunkdb.follow` is 36 bytes. Its integers are little endian.

| Offset | Field |
|---|---|
| 0 | `CKFP` (4 bytes) |
| 4 | Format `1` (`u16`) |
| 6 | Reserved zero (`u16`) |
| 8 | Nonzero upstream catalog epoch (16 bytes) |
| 24 | Upstream catalog revision (`u64`) |
| 32 | CRC32 of bytes 0–31 (`u32`) |

The exclusive writer creates or replaces this file atomically with file and directory sync after applying the event. After restart the exclusive writer syncs the parent directory on first reading a valid position. Missing means APPLY CATALOG has no upstream position. A malformed record fails APPLY CATALOG and position queries on the exclusive writer and is an error in `chunkdb_verify`. Backups leave it out.

[Storage format index](../STORAGE_FORMAT.md)
