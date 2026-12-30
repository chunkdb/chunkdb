# Disk space limits

The server can refuse writes before the disk is full. Two limits exist, and both are off by default.

| Limit | Refused when | Reply |
|---|---|---|
| `--min-free-disk-bytes` | The file system of `--data-dir` has fewer bytes available. | `DISK_FULL reason=min_free_disk` |
| Table option [`max_disk_bytes`](../reference/tables/options.md#options) | The table's files take at least that many bytes. | `DISK_FULL reason=max_disk_bytes` |

A refused statement changes nothing. See [Disk-full replies](../protocol/disk-full.md) for the reply fields.

## Refused statements

Both limits refuse SET BLOCK, DELETE BLOCK, SET CHUNK, SET CHUNKS, area writes, COPY, MOVE, COMMIT with writes, CREATE INDEX, PROMOTE TABLE, and APPLY or APPLY GROUP that advances a follower.
`--min-free-disk-bytes` also refuses CREATE TABLE, RESTORE TABLE, MIGRATE, and APPLY CATALOG that creates followers.
Reads, DROP TABLE, ALTER TABLE, FLUSH WAL and the statements of an open transaction before its COMMIT still run.
[Expiry sweeps](../reference/tables/expiry.md#expiry) still delete expired blocks.

## Sampling

The server samples at startup and every `--disk-check-ms`. Writes between samples can cross either limit or fill the file system, so leave a margin.
A sample lists the files of each table with `max_disk_bytes`, including its shared durability log. Raise `--disk-check-ms` for tables with many chunks.
ALTER TABLE ... SET max_disk_bytes requests a sample immediately.
A refusal ends when a sample shows enough free space or a table below its limit.
If free space cannot be read, the last result stands and the server log reports it. An incomplete table scan keeps that table's last result.
At a table's limit, maintenance can rotate and retire its shared durability log to free space. That needs some free space on the file system while it runs.

See [Disk full](../durability/disk-full.md#disk-full) for writes that meet a full disk, and [Server flags](../SERVER_FLAGS.md#disk-space).
