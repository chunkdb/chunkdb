# Options

| Option | Meaning |
| --- | --- |
| `durability_mode` | `'relaxed'`, `'fsync-wal'`, or `'fsync-checkpoint'`; see [Durability](../../durability/write-acknowledgements.md). |
| `checkpoint_updates`, `checkpoint_wal_bytes` | Updates or WAL bytes that trigger checkpoints. |
| `wal_group_commit_updates` | Writes per WAL batch. |
| `checkpoint_compression` | `'none'` or `'zrle'` for new images. |
| `var_max_chunk_bytes` | Encoded text and bytes across both column domains of a chunk. The default is 1048576 bytes. |
| `feed_buffer_bytes` | Live feed history and output; default 67108864 bytes. |
| `slot_max_bytes` | Retained history per durable slot; default 1073741824 bytes. |
| `follower` | Standalone CREATE TABLE only. Takes the primary table's nonzero epoch as a quoted string of 32 hex digits and requires REPLICATION and the `feed_slots` table feature. The table takes writes through [APPLY](../feed/apply.md#apply). |
| `expire_column` | A `u64` block column, as a name or quoted name, holding expiry times in Unix milliseconds for sweeps on primary tables. Use `NULL` or `''` to disable expiry, the default. See [Expiry](expiry.md#expiry). |
| `max_disk_bytes` | Sampled limit on the table's regular files, including any shared durability log files. At the limit, writes can answer `DISK_FULL reason=max_disk_bytes`. Unset by default. Set it to `0` to remove it. |

On a directory where the feature is disabled, an administrator can run `ENABLE FEATURE 'feed_slots'` before creating a follower.
The checkpoint thresholds, WAL batch threshold, feed budget and slot budget must be positive integers. WITH rejects duplicate option names.
DESCRIBE lists `max_disk_bytes` only when the table sets it; see [Server flags](../../SERVER_FLAGS.md#disk-space) for when it is checked.
Unset limits inherit server defaults each time the table opens; explicit table values persist across restarts.
DESCRIBE reports effective limits; changing another option preserves whether a limit inherits.
See [Server flags](../../SERVER_FLAGS.md#persisted-table-options) for option defaults and ranges.

[Table reference index](../TABLES.md)
