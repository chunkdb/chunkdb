# Table directory guard

`data_dir/chunkdb.swap.pending` is an owner-only decision record with the following fields in order. Integers are little-endian.

| Field | Encoding |
| --- | --- |
| Header | `CKSW`, version `u16` = 1 for swap or 2 for promotion, reserved `u16` = 0 |
| Data directory | 16-byte directory identity |
| First table | Name length `u8`, name bytes, 16-byte table identity |
| Second table | Name length `u8`, name bytes, 16-byte table identity |
| Parked suffix | 8 bytes, rendered in byte order as 16 lowercase hex digits |
| Promotion seal (version 2) | Inventory length `u64`, 32-byte SHA-256 of the inventory, manifest length `u64`, 32-byte SHA-256 of the final successor manifest |
| Checksum | CRC32 `u32` over all preceding bytes |

Table names follow the [directory name rules above](directory-layout.md). A swap has two names in strictly increasing order. A promotion repeats the same name with the old follower identity first and the staged primary identity second.
All identities are nonzero, and the two table identities differ.
Publication syncs the temporary file, moves it to the pending name without replacement, and syncs the data directory.
Windows moves the first table to `tables/.chunkdb.swap.<suffix>/`, the second to the first name, and the parked table to the second name. Each move refuses an existing destination.
After syncing `tables/`, it removes the guard and syncs the data directory again.
Writer recovery validates the directory identity and both table manifests, determines the next move from the identities found at the three paths, writes a fresh copy of the guard, and finishes the remaining steps.
The parked table is part of the catalog's owner scope and epoch checks before recovery.

For promotion, the successor starts at `.chunkdb.staging/<name>.<suffix>/`. Publication checks that each rename source and its destination parent share a device or volume. The guard checks that the successor is a primary of the recorded new epoch and that its lineage names the recorded follower epoch. Both manifests must belong to the directory's commit owner scope when one is present. Recovery requires the version 2 seal for promotion.
Recovery accepts three layouts in order. The follower is under `tables/<name>/` and the successor is staged. The follower is parked at `.chunkdb.staging/<name>.<suffix>.old/` and the successor is staged. The follower is parked and the successor is under `tables/<name>/`.
The sibling `.chunkdb.staging/<name>.<suffix>.inventory` uses the `CKBP` version 1 backup inventory encoding with a zero creation time and no table cuts. It records the relative path, length and CRC32 of every regular file in the prepared successor except `table.manifest`, which the guard seals separately. The writer syncs the inventory and final manifest before publishing the guard. The verifier and writer recovery check the seal, the exact set of files, their lengths and checksums, and the successor's storage records. Writer recovery checks these before moving either directory. Damage keeps the guard pending and preserves the follower. If the first move is refused and both original paths are still confirmed, the writer removes the guard and syncs the data directory before keeping the follower.
The move that parks the follower is synced in both parent directories before the path is reused. Both parents are synced again after the successor moves in. The guard is then removed and the data directory synced before the parked follower is eligible for staging cleanup.
The successor uses the existing lineage and name-floor options, and omits follower option 14. Its staged clock record holds the fork revision plus one. Opening the primary raises the live clock above its name floor when needed.
Secondary index definitions stay in the sealed manifest. The copy omits derived index files, which writer open rebuilds under the new epoch.

If the guard is absent on exclusive writer startup, recovery syncs the data directory before a later operation can reuse a name or discard staging.
An invalid record or layout refuses writer startup and leaves the record in place.
Windows, Linux and macOS builds recognize the guard. It uses no feature bit. Builds that support only `CKSW` version 1 refuse a pending version 2 promotion.

`.chunkdb.table_generation` is a 24-byte record containing `CKDG`, a 16-byte generation identity and a little-endian CRC32 `u32` over the first 20 bytes. Before moving a guarded directory, the writer replaces and syncs this record after the guard is durable. Read-only startup samples the generation, which may be absent, before checking for a guard and again after opening the table inventory. It refuses to start if either guard check finds a pending decision or the generation changed. Multi-process startup also refuses a pending guard.
