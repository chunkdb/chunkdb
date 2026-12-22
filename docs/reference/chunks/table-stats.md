# Table stats

SHOW TABLE STATS needs READ on the table, or MONITOR.

| Field | What it measures and when it changes |
| --- | --- |
| `epoch`, `revision`, `dims`, `retained_deletion_floor` | Table epoch, completed revision (null on a read-only server), number of axes and the lowest revision accepted by [SCAN CHUNKS with SINCE](tombstones.md). |
| `chunks`, `present_blocks`, `tombstones` | The coordinate index's counts of populated chunks listed by SCAN CHUNKS, occupied block positions and currently retained deletions. `present_blocks` includes positions with zero or NULL values. Chunk metadata and tombstones contribute zero blocks. A writer reads the counts in constant time. A read-only server refreshes the index from committed storage as it does for scans. Each transaction publishes its changes to `chunks` and `present_blocks` together. |
| `loaded_chunks`, `cache_bytes` | The count of cached chunks and the table's share of the cache budget estimate. The estimate includes chunk objects, payload, presence, variable values and offsets, chunk columns, WAL batch and write scratch allocations. The shared WAL stream pool has a separate [stream limit](../../SERVER_FLAGS.md#wal-streams-and-resident-chunk-memory). Each referencing chunk is charged for shared chunk-column state. The charge is refreshed at cache load, read-only refresh and checkpoint, and released when the cached instance is freed. Between those events it can lag changes to the buffers. |
| `slots`, `watches`, `feed_bytes` | Durable slots including lost slots, open watches including slot watches, and the table's current live feed memory charge. |
| `history_bytes`, `open_transactions` | The current charge for retained chunk states, including bookkeeping, and the number of snapshots still registered for this table. A transaction can hold a snapshot of the table before accessing it. |
| `files`, `disk_bytes` | Regular files under the table's directory and the sum of their lengths, including the local feed archive, any shared durability log files, metadata and auxiliary files. |
| `image_bytes`, `wal_bytes` | Lengths of live checkpoint images and live WALs at canonical coordinate paths. |
| `index_bytes` | Lengths of the coordinate inventory, shard logs and per-chunk count files, plus regular files in secondary index directories owned by the table, including replacement directories. |
| `archive_bytes` | Lengths of regular files in the table's local feed archive (`.chunkdb.feed/`), including retained WALs, pinned base images and base descriptors. Included in `disk_bytes`. |
| `wal_archive_bytes` | The archiver's last completed count. With `--archive-dir`, it counts sealed WAL lengths in the table epoch's directory at the destination. With `--archive-command`, it counts sealed WAL lengths staged locally for shipment. Null when disabled or unavailable. |
| `wal_archive_state` | `disabled` when continuous archiving is off, `available` after a successful observation including an empty archive, or `unavailable` before a complete observation or after its file usage could not be measured. A directory-mode archive whose previously observed directory disappears becomes unavailable on the next observation. |

Outside a read-only index refresh, the in-memory counts take constant time to sample. The statement releases its table lease before listing local regular files and reading their lengths. Work grows with the number of entries under the table directory. Cancellation and statement timeouts stop the listing between entries. The archiver checks destination availability and advances each changed directory's sample in batches of up to 256 entries between passes. It publishes the total after a complete observation of the directory. A running sample can leave the previous total visible until the directory is stable long enough to finish.
Concurrent file changes can affect what is counted. A missing or replaced table returns NO_TABLE. An unreadable table manifest returns INTERNAL and removes the local file gauges at the next sample. An unsigned 64-bit overflow in the local totals returns OUT_OF_RANGE. An unavailable continuous archive leaves the other fields available.

[Chunk and area reference index](../CHUNKS.md)
