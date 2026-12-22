# Quarantined chunks

`chunkdb_admin quarantine` sets a damaged chunk's files aside under the exclusive writer lock. It requires a standalone directory and a primary table.

Each run makes an entry `.chunkdb.quarantine/<chunk stem>.<Unix ms>.<nonce hex8>/` in the table directory, such as `C_3_-1.1795529706868.1a2b3c4d`.
It hard-links the chunk's WAL and image there under their own names, syncs them and the entry, then publishes `quarantine.record` by synced atomic replacement:

1. `CKQR`, format `1:u16`, dimensions `u8`, zero `u8`, table identity (16 bytes).
2. Each active chunk coordinate `i64`, quarantine Unix milliseconds `u64`, file count `u32` (1 or 2).
3. Each file: name length `u32` and the chunk's `.chk` or `.wal` name, length `u64`, CRC32 `u32`.
4. CRC32 over all preceding bytes.

It then marks every healthy slot and all of its partitions to resync, [empties a shared durability log](shared-durability-log.md#offline-settlement) and removes the live WAL before the live image, syncing the large-chunk directory after each.
A rerun removes this chunk's entries without a record and matches each remaining live file to a recorded name, length and CRC32.
It verifies every saved file against the record before removing any remaining live files or reporting the chunk as already quarantined.
It refuses a chunk whose deletion boundary sits in a log the inventory does not list, since recovery needs the chunk's files to admit it.
Writers, backups and restores ignore `.chunkdb.quarantine/`; `chunkdb_verify` reports each entry as information, and as a warning a malformed record, an entry without a record, or a live file its record holds.
