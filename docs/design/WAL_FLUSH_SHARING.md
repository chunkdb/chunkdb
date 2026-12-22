# Shared durability log

New `fsync-wal` tables use this log by default. One sync can then make the writes of several chunks durable.

[Shared durability log format](../storage-format/shared-durability-log.md) gives the bytes and the recovery rules. [Feature activation](../reference/tables/feature-activation.md) tells how to enable it for an existing table.

## Scope

Each table has its own log in `.chunkdb.durability/`. The table feature `shared_durability_log` (bit `0x10000`) owns it.

- A new table gets it when its mode is `fsync-wal`, WAL archiving is off and the server is the only writer process. `--no-shared-durability-log` selects native WAL for new tables.
- `fsync-wal` and `fsync-checkpoint` use the log in the same way. A marked table cannot be `relaxed`.
- Followers, WAL archiving, several writer processes and replication groups need native WAL.
- `chunkdb_server --print-replication-genesis --convert-shared-durability-log` turns the marked tables of a stopped directory back into native WAL.

Every chunk still has its own WAL. Without the shared log, each changed write syncs that file on its own.

## Group commit

1. The writer appends its frame to the chunk's WAL, without a sync. The frame carries flag `0x2`.
2. It hands the frame and its place in the chunk's WAL to the log.
3. One waiting writer takes the whole waiting list. It writes the list as one checked group and syncs the segment once.
4. A successful sync wakes this group and one writer that leads the next group. Every writer of the group then publishes its change and replies. A failed sync wakes every affected writer.

Writers that arrive during the sync form the next group. There is no timer, and a single writer starts at once.

If the group's write or sync fails, the table is fenced and every waiting write is refused. A write has an unknown outcome only when its bytes may have reached the log and cannot be removed.

## Recovery

The writer reads the log before it resolves intents and before it replays any WAL.

- A complete group is recovered, also when its client got no reply. An incomplete last group is discarded whole.
- The frames of the log are merged with each chunk's WAL. A missing or doubtful frame is written again and synced.
- A complete flagged frame in a WAL without a matching group is removed, unless a checkpoint or the settled cut covers it.
- A different valid frame at the same place, or damage before a later group, stops recovery.

A checkpoint syncs the WAL and then writes a coverage record. The record stops old groups from being replayed into a new WAL of the same chunk.

The `settled` record names the part of the log that every WAL already contains. Recovery starts there. After a clean shutdown the writer can skip the inspection of all WALs. After a crash it walks them once to find flagged frames without a group.

## Segments

A segment has a target of 16 MiB, set by `--shared-durability-segment-bytes` from 1 MiB to 64 MiB.
The server fills a new segment with zeros and syncs it first, so a group does not change the file's length. A table with `max_disk_bytes` starts with a header only and grows.

At the target, a maintenance worker prepares the next segment while writes continue. It then switches, syncs what the old segment still covers, advances `settled` and deletes the old segment. A table can hold two segments during that time.
If the disk is full, the next segment is created without the zeros. A table at its size limit rotates earlier.

## Other paths

| Path | Rule |
| --- | --- |
| Conditional chunk writes | Make the chunk's earlier writes durable, then append and sync one native frame. |
| Transactions and area writes | Use native WAL syncs and their intent or directory decision. |
| Expiry | Uses the log as an ordinary write does. |
| Slots | Read the chunk WALs, which hold every frame. |
| Backup | Copies the WALs of the cut and syncs them. BACKUP TO adds an empty log, and BACKUP STREAM produces a native table. |
| Read-only server | Reads the WALs beside a live writer. If the writer stopped, it needs the record of a clean shutdown. |
| Offline quarantine | Settles the log into the native WALs and empties it before removing the chunk's files. |

## Measurements

`world` in `fsync-wal` mode, keyspace 2048, 16 clients, 400,000 requests, three runs for each path. `84e110c0`, AMD Ryzen 5 4600H, SATA SSD with write-back cache, ext4, Release.

| WAL path | Requests/s | p50 ms | p99 ms |
| --- | --- | --- | --- |
| Shared, 16 MiB segments | 13,980–14,556 | 1.21–1.22 | 3.37–3.38 |
| Native | 2,569, 2,569, 7,883 | 2.37–2.38 | 296.8, 263.9, 5.0 |

Each shared run rotated twice and put 7.62 to 7.63 writes into one sync. With one client at `438c7fcb`, `world` ran at 1,829–1,859 requests/s on the shared log and 922–936 on native WAL.

A frame is written twice on the shared path, once to each file. The gain depends on the cost of a cache flush on the drive.

## Remeasurement

Use one build for both paths, the same file system and drive settings, and alternate the order. On Linux point `TMPDIR` at a directory on the drive under test.

```sh
for writers in 16 1; do
  for path in --no-shared-durability-log --shared-durability-log; do
    chunkdb_server_bench --server-mode spawn --tests world,canvas,simulation --keyspace 2048 \
      --clients "$writers" --server-workers "$writers" --pipeline 1 --durability-mode fsync-wal \
      "$path" --requests 20000 --system-stats --output json
  done
done
```

Record requests/s, p50, p99 and `system.engine_wal_changed_writes_per_sync`. Add `--wal-durability-timing` in separate runs for the time of syncs, appends and queue waits:

- mean sync: `engine_wal_durability_sync_s` / `engine_wal_durability_sync_calls`
- mean group: `engine_wal_shared_group_writes` / `engine_wal_shared_groups`
- mean queue wait: `engine_wal_shared_queue_wait_s` / `engine_wal_shared_group_writes`
- rotations in the run: `engine_wal_shared_rotations`

To compare two builds, use the paired profiles. The first command measures the noise of one build:

```sh
AFTER_BUILD_DIR/chunkdb_budget_compare BEFORE_BUILD_DIR BEFORE_BUILD_DIR \
  --profiles fsync-wal-world-shared --noise-floor --window-id WINDOW \
  --markdown noise.md --json noise.json
AFTER_BUILD_DIR/chunkdb_budget_compare BEFORE_BUILD_DIR AFTER_BUILD_DIR \
  --profiles fsync-wal-world-shared --noise-reference noise.json --window-id WINDOW \
  --markdown budget.md --json budget.json
```

`fsync-wal-world-shared` uses the shared log on both sides and checks for regressions. `fsync-wal-world` compares native WAL before with the shared log after. It requires four changed writes per sync, twice the median throughput and a p99 at or below the native one.
