# Disk-full replies

`DISK_FULL reason=min_free_disk` refuses a request before it changes anything and reports `available` and `limit` when free space is below `--min-free-disk-bytes`.
`DISK_FULL reason=max_disk_bytes` also leaves the request unapplied and reports `table`, `used` and `limit` when the table's files reach its option.
`DISK_FULL reason=disk_full` means the file system reported no space and leaves ordinary block and chunk writes and transaction commits unapplied ([durability](../durability/disk-full.md#disk-full)).
This also covers a WAL write or close during eviction when the WAL can be cut back successfully. The request that triggered eviction stops before applying a mutation.
BACKUP TO and RESTORE TABLE also return `DISK_FULL reason=disk_full` when copied-file I/O reports that the filesystem is full. BACKUP TO also reports this error if the filesystem is full when it replaces a staging file.
A catalog change can report `reason=disk_full` after publication, such as when a rename completes but its directory sync fails, so inspect the catalog state before retrying.
