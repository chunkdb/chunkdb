# WAL archive and point-in-time restore

The server and `chunkdb_restore` implement this design.

A writer started with `--archive-dir <path>` or `--archive-command <cmd>` copies every sealed WAL segment of every table to an archive, with a retention bound.
`chunkdb_restore <backup-directory> <target> --archive <path> --seal-ms <capture-ms>` rolls a BACKUP TO directory forward to a chosen seal. `--until-revision` restores one table through a chosen revision. `--until-time` restores a catalog or one table through a chosen WAL commit time.
See [Backup scope](#backup-scope) for the role of streamed backups.
The [backup design](BACKUP_DESIGN.md) defines cuts, pins and publication; [Feed slots and archives](../storage-format/feed-archives.md) defines segments and base descriptors.

## Terms

A segment is one chunk's WAL between two checkpoints: `C_<coordinates>.<first>-<last>.wal` with its `.base` descriptor, whose base revision is the image the WAL was written on.
A checkpoint seals the segment: it publishes the new image and renames the WAL into `.chunkdb.feed/`; a sealed segment never changes.
A pass is one run of the archiver over all tables; it ends with one seal record.
A table's seal point S in a record means: every frame of the table at or below S is in a segment listed by this record or an earlier one of its chain.
A positive time bound B of a sealed table, in a record with certified bounds, promises that every frame above S has a commit time at or above B.
A chain is the run of seal records of one data directory written while archiving stayed on; each record names its predecessor.
A random chain ID is persisted with the local session before its first seal.
Starting with archiving durably enables the existing directory feature `wal_archive`. An operator explicitly activates `wal_archive_time` through `ENABLE FEATURE` and restarts with archiving to publish time certificates. A writer without active time certification publishes seals without the certified flag and keeps zero time bounds.

## Sealing

Archiving makes every checkpoint take the archive path that feed slots use, so frames are never dropped with a WAL; checkpoints then sync their images in every mode.
Writes keep WAL prefix boundaries as they do for an active slot; without the archive flags the write path is unchanged.
A table needs the `feed_slots` feature, which new tables have; a writer refuses the archive flags for a table without it, for `--read-only` and for multi-process opening.

One archiver thread serves the server and runs a pass at start, every `--archive-interval-ms` (60000) and at clean shutdown. Per table, under a shared catalog lease:

1. If time certification is active and only the archiver's lease is present, raise the table clock to the maximum of the wall clock, the directory floor and the current table clock. A read-modify-write on the existing lease counter orders that advance before later acquisitions. If the count still shows one lease, all older writers have completed and S can be sampled as next revision minus one. Advance the directory floor to the resulting bound B. An overlapping lease leaves B at zero and the pass samples an ordinary revision cut. Followers always use zero because APPLY carries the primary's timestamps.
2. Wait until producers bounded at or below S finish, then seal the sampled revision. Outside a pause, time sampling leaves table admission open. It can contend on the shared lease counter and clock atomics and adds no locks or clock reads to requests.
3. Flush and sync the staged WAL batches up to S, as a slot synchronization does.
4. Checkpoint every chunk whose live WAL holds a frame at or below S; each such frame is now in a sealed segment.
5. Hard-link every sealed segment, its descriptor and any pinned base image not staged yet into `.chunkdb.archive/table.<epoch>/`. Sync that directory and its parent before feed retention can remove the `.chunkdb.feed/` names, including on retry.
6. Stage the table manifest when it changes. A new segment is linked only after its manifest is durable in the same directory, so a retry can check pending segments even after DROP TABLE.

Under constant load the archiver almost never has the only lease, so a restore to a time would have no points. After three passes of a table without a time bound, the next pass closes its admission until the archiver has the only lease, samples B and S, and opens it before step 2. The pause has a strict limit of 50 ms for all tables of a pass together, because one commit can need several of them. The tables that wait longest come first. A table that used the whole limit without success gets its next pause after three more passes. A cross-table commit or a write with a request ID takes its leases before it waits for the commit slot of the directory. So the pause drains the whole queue of that slot, and a long queue can use up the limit in every try. Writes and reads wait for the end of the pause. A transaction that takes its snapshot during it gets `CONFLICT reason=snapshot_busy`, as during a backup cut.

A table with a [shared durability log](WAL_FLUSH_SHARING.md) takes the same steps. Its frames keep their flag in the segment. A chunk stays locked until the shared log is synced or the frame is cut off, so a segment has no unacknowledged frame. The checkpoint writes the coverage of the chunk to the shared log before it publishes the image, so recovery never writes into a sealed segment.

A checkpoint deferred by a running backup leaves the table without a seal point in this pass; its staged files still ship.
Capture samples names, epochs, manifests, users, the migrations ledger and the catalog timestamp under the backup metadata gate and catalog operations mutex. This keeps table DDL and grant changes on one side of the same decision. Capture releases both locks before staging the bytes. The seal's capture timestamp advances past its predecessor and any assigned attempt even when the wall clock moves backwards.
An unavailable table lease records `busy`; a catalog or store fence records `fenced` with its reason; either state lets the other tables seal normally.
An unsealed, busy or fenced table carries its last published seal revision, time bound and matching manifest when available.
A busy table that has never had a captured manifest appears with no manifest or position.
If a table's manifest changes between capture and sealing, or a backup defers its checkpoint, it is unsealed for this pass.
A catalog-wide pending migration decision blocks the complete capture until startup recovers it.
The lease is released before shipping, so a slow archive never delays DDL; staged links survive DROP TABLE.

## Shipping and seal records

The pass verifies each staged WAL against the table manifest and segment name. It computes the inventory checksums over the validated header and complete frames. Shipment must match those bytes, including when reusing a destination file or retrying a staged seal. For `--archive-command` the writer checks the local segment before and after the command.
The pass ships the required files except the ID file, then publishes its seal record, then removes the staged files the record lists. A listed manifest stays while segments staged after the record are pending.
The writer syncs the record in `.chunkdb.archive/directory.<id>/`, ships the ID file that it lists, ships the record, then atomically replaces and syncs `.chunkdb.archive/chain`. Cleanup removes the listed dependencies, syncs surviving epoch directories and the catalog staging directory, and syncs the staging parent after removing empty directories. Only then does it unlink the staged record and sync its directory.
The staged record is the intent: a writer start that finds one ships the same bytes again (equal bytes count as shipped), points `chain` at it and removes it before its first pass, so a record published before a crash stays the predecessor of the next one.
Recovery validates the bound destination and the intent's dependencies before shipping the seal.
For `--archive-command` the exact command and its success acknowledgements bind the destination; the operator must keep that command pointed at the same archive for the lifetime of the chain.
`--archive-dir` creates an exclusive [owner-only](../storage-format/file-permissions.md) temporary file, streams and syncs its contents, renames it without replacing and syncs the directory. An existing file is compared byte for byte and synced along with its directory before it counts as shipped.
`--archive-command` runs through the system shell with `%p` the local path, `%f` the archive-relative name and `%%` a `%`; exit status 0 means shipped, and the command must accept a file it already shipped with equal bytes.
A failed pass is retried every interval; staged files stay in the data directory meanwhile, and SHOW STATUS shows `archive` with the error and the staged bytes.

`table.<epoch>/` holds segments, descriptors, pinned base images and manifests `table.<schema version>.<SHA-256>.manifest`. `directory.<data-directory id>/` holds `seal.<capture Unix ms, 20 digits>`, `users.<SHA-256>`, `migrations.<SHA-256>` and `requests.<SHA-256>`.
A seal record holds the data-directory id, its capture time, its predecessor's capture time (zero at a chain start), the users and ledger file names, and each table's name, epoch, state, manifest, position when known and file inventory.
Every table of the catalog appears in every record, including idle, busy and fenced tables.
A record is published only after every file it names is durable in the archive.
The publisher freezes the coverage digest of each seal, including the shipped inventory and the SHA-256 of each file. Serialization writes the recorded coverage and computes the transport CRC separately. A removed or moved member therefore fails coverage even if the record's CRC is valid.
A record also has typed sections, so that a later version can add a field without a new layout. The section `commits` holds the last cross-table transaction at the catalog capture, which tells a later restore whether a table that a commit names was dropped or is not covered yet. It also lists the results of request IDs since the previous record.
Starting without archiving ends the local session.
Before staging an intent for a time-certified seal, the publisher syncs any advance of `.chunkdb.archive/time-floor`. The new chain pointer also records the floor, even if a later seal omits a table that helped establish it. Startup checks the floor against that published value and every staged certificate before opening tables. Every table opened or reopened in the chain starts at that floor.
`.chunkdb.archive/chain` holds the last published record's name; a writer start with archiving reads it as the predecessor after finishing a staged record, and a writer start without archiving, or an offline tool that changes table files, removes `.chunkdb.archive/` before any table opens, so the next record starts a new chain.
Two records naming the same predecessor are a fork, which only two writers of one copied data directory can make; restore refuses it.

## Retention

`--archive-retention-ms` (0, keep all) applies to `--archive-dir`; a command's destination keeps its own retention.
A pass takes k, the newest record captured before now minus the bound, and removes older records oldest first; it removes the pruned records before unlinking any segments or descriptors they list.
A segment or descriptor listed again by a kept record stays in the archive.
A busy, fenced or otherwise unsealed table keeps the history carried by its last published position; before pruning old records the newest seal re-lists its segments and descriptors that no remaining record would name.
Retention of other tables continues at their own seal positions.
A segment listed only by removed records has its last revision at or below k's seal point of its table, so no state at or after k needs it.
Files of tables absent from k go with the last record listing them; manifests, users and ledger files are small and stay, since a later record can name one again. An ID file goes with the last record listing it.
Restore requires the backup's recorded anchor to be present in its chain.
The archiver persists a deletion intent before pruning a seal, so a later pass can resume removal after a crash.

## Point-in-time restore

The restore reads the archive from a local path; with `--archive-command`, fetch the destination first.
`chunkdb_restore <backup-directory> <target> --archive <path> --seal-ms <capture-ms>` restores each sealed table to its revision in the selected seal.
Restore reports and omits a busy, fenced or otherwise unsealed table because the selected seal cannot certify its state at that cut; the message gives its last position when known and the fence reason when present.
Healthy tables still restore normally, and `chunkdb_verify --archive <path>` checks the stored records and referenced file inventory.

### Selection by revision or commit time

`--until-revision n` selects the sole table in the backup or takes its name there from `--table`. It follows the backed-up epoch through renames and restores only that table into a new catalog. The inclusive range runs from the backup cut to the highest compatible `sealed` entry. Reserved revisions without a frame still denote a prefix. A busy or fenced entry adds no coverage. A drop or epoch replacement ends coverage. A higher deletion floor ends coverage for a pre-compaction backup, and a follower's first decreasing sealed revision ends coverage for the earlier anchor. Earlier compatible seals still certify their cuts. Take a fresh backup to resume roll-forward after either boundary. R is the first compatible seal that certifies n. Its table name, manifest, users and ledger determine the restored catalog.

Revision restore verifies the ordered records from the exact backup anchor to the newest seal of that chain before selecting R. It verifies the selected epoch's listed files through R, including segments that overhang the requested cut. It verifies each pinned image against its descriptor, then reconstructs the archived state from that image, a retained-empty base or a never-written base. The join compares revision, WAL commit time, presence, values and chunk columns under the selected schema. This permits checkpoints re-encoded at the same revision after a schema change. At later joins restore checks the next descriptor base against the previous segment's result. All needed chunk chains are checked before appending archived frames. The append checks the source files again and takes whole frames. All members of a table transaction share the same revision. GROUP frames are refused.

Revision and time restore claim the destination with an operation-specific payload in the existing incomplete restore guard and keep the writer lock while they work. Restore creates each missing ancestor with a marker for the outstanding parent sync. It clears the marker after the parent sync, including on retry. The guard records native identities before the private staging child or any installed entry appears at the destination. A retry takes the same lock, moves each candidate into a private sibling directory and verifies its identity there before deleting it. A foreign replacement stops the retry and is preserved. Restore installs the catalog manifest last, syncs the installed names, then records the request and catalog identities in the installed guard. A matching retry can finish guard removal after archive retention prunes its source seals. A sync failure after guard removal reports an unknown outcome and preserves the files because a read-only opener may already hold the generation.

The chain from R back must reach the exact seal the directory backup recorded before taking its table cuts.
A seal timestamp selects a record, and the chain ID and predecessor links establish continuity even if the wall clock moves.
For exact-seal restore, each table of R is rebuilt from the backup when its epoch is there, or from empty when its epoch first appears after the backup with a manifest without lineage. A table restored by RESTORE TABLE after the backup needs a backup of that epoch.
Per chunk, the required segments must exist with their listed length, CRC and SHA-256. The first segment must join the backed-up state, and each later base must match the state at the previous segment's last revision.
Frames above the chunk's backup revision and at or below n are appended to the copied WAL, or to a new WAL for a chunk the backup lacks; the writer's first open replays them and finds new chunks by their files.
For revision restore, R seals under a lease using the captured manifest. Its schema history covers the data sealed with it. A schema change with no associated write can be reflected if it was captured in R.
Rebinding then gives the table a new epoch with lineage (old epoch, n) and a clock above n, as a restore at cut n; the output lists each table's epoch and n.

### Commit-time cuts

Time restore requires a backup recorded after a seal with certified time bounds. `BACKUP TO` stores a capture-through time at least as high as its creation time, its anchor, the wall clock at the end of capture, and the observed table clocks and directory time floor. Restore raises that lower bound to cover any higher timestamps in the verified backup images, WAL or retained coordinate identities. This also covers an earlier write recovered from disk after a clock regression.

Select the catalog record R as the newest record captured at or before the requested Unix millisecond T. Use its names, users and ledger. The whole catalog is selected by default. `--table` selects one name as of R. Each selected table must be sealed at R and have a compatible certified cut at or after R with B greater than T. A zero bound adds no time coverage. A higher deletion floor ends coverage from the earlier backup for that epoch. Report the actual inclusive ranges when R or a time certificate is unavailable. An epoch first created after the backup can replay from empty as in exact-seal restore, and a restored epoch needs a backup of its own.

For each selected table, choose the first such certifying seal, then stop immediately before the lowest post-backup revision with a WAL frame whose commit time exceeds T. In the absence of such a frame, use the certifying seal's revision. This is the largest valid revision prefix. A later revision can have a lower timestamp after a write stamps before reserving its revision. File times play no part. Use the catalog seal's manifest unless an included frame needs a newer schema. In that case use a manifest for the exact required version from a seal through the certifier, or refuse the cut. Scan seal summaries one at a time, retaining seal identities, the selected catalog and terminal frontiers for the selected tables. Reopen the records for those tables' inventories and first certifying seals and check their coverage again. Verify the archive file inventories and joins for all selected tables before appending any WAL. Then publish the catalog under the same destination guard used for revision restore.

Transactions within a table have one revision and commit timestamp across their WAL frames and therefore stay whole. Followers lack a certified time bound because the archive does not receive a primary clock watermark.

A table manifest at the selected seal can precede write-tag activation even when a later time certificate covers a tagged frame at or before the restored cut. Restore validates the frame under the certifier's feature mask and enables `write_tags` in the restored catalog and its table manifests if the installed prefix needs it. A marked frame of a shared durability log enables that feature in the table manifest in the same way. It also sets a `relaxed` table to `fsync-wal`, because only a synced table can have the log.

### Commits over several tables

A commit over several tables takes no other path while archiving is on, and the archive has no file for it. The first frame of each changed table carries the TXN TLV: the transaction ID and the name and epoch of every changed table. A commit retires its decision before it releases its chunks, so a sealed segment has only frames of decided commits. All tables of a commit have one commit time.

A pass seals the tables one after another, so one seal can hold a commit in one table and lack it in another. Restore therefore aligns the cuts. It starts with the cut that the restore point selects for each table and reads the archived frames above the backup cut through the certifying seal. Then it repeats one rule until no cut changes: if a table holds a commit that another table of the commit cannot hold, the cut of the first table moves to the revision before that commit. The result has every commit in all of its restored tables or in none, and it is the largest one that does. A cut never moves below the backup, because a backup holds whole commits. The tool prints each moved cut. Ordinary commits of the table after the new cut are left out too, and a later restore point contains them.

For a table that a kept commit names, restore decides as follows. The catalog seal is the seal that supplies the table names.

| Table | Result |
|---|---|
| Restored, with a frame of the commit at or below its cut | The commit is whole. |
| Restored, with the frame above its cut, or certified by a seal whose `last_txn` is below the commit | The commit goes. |
| Restored, without a frame, and certified by a seal whose `last_txn` covers the commit | The archive is damaged. Restore refuses. |
| Named by the catalog seal, but not restored | The restore would split the commit. It is refused with `split_transactions`, or allowed with `--allow-split`. |
| Not named by the catalog seal, and the commit is at or below its `last_txn` | The table was dropped before. The commit is whole. |
| Not named by the catalog seal, and the commit is above its `last_txn` | The table is newer than the catalog. The commit goes. In a restore of one table, the restore would split the commit. |

A restore of one table leaves out a newer table in any case. A lower cut would not make the commit whole, so `--table` with `--until-time` refuses it, or keeps it with `--allow-split`.

The last two rows hold because a commit keeps its leases until the directory has stored its transaction ID, and a table joins or leaves the catalog under the same mutex under which a pass reads `last_txn`. After a failed rename the seal can have a fenced name without an epoch. A table that the seal does not name can then be that one, so it counts as left out.

The frames of a follower table carry the transactions of the source, so `last_txn` says nothing about them. If no frame shows that another follower has the commit, the commit goes. A table that no seal of the chain names was never mirrored, and the commit is whole without it. A table that only a later seal names is newer than the catalog.

With `--until-revision` the cut is exact and never moves. A commit that names any other table of the catalog, or a newer one, is split. The split check also covers the frames that only the WALs of the backup hold. A commit that a checkpoint absorbed into images has no TLV left and is not reported.

A time cut can end before `commit_groups` was enabled in the selected catalog. Restore then removes the TLV from the frames that it appends. The new epoch would drop it in any case.

`chunkdb_verify --archive` reports `wal_archive_transaction_split` for a commit above the `last_txn` of the oldest kept seal if a table has no frame of it through the first seal that covers the commit and seals the table. It does not check follower tables.

### Results of request IDs

A commit with a [request ID](../protocol/request-ids.md) also takes no other path while archiving is on. Its frames do not name the ID. The result is in the decision and then in `chunkdb.requests`, before the revision of the commit is complete.

After the last table of a pass is sealed, the pass copies the results after the last published seal into an ID file. So the chain has the result of every commit that a sealed table holds. The pass takes the lock of the results only to sample the range, and it reads through an open handle. Appends extend the file behind the range, and a rewrite replaces the name. A slow archive therefore does not delay a commit.

The name of an ID file is the digest of its results, so a pass with a new result makes another file. The pass therefore ships the ID file only after the record that lists it is staged. A failed pass before that ships none, and each retry after that ships the same file.

`chunkdb.requests` drops results that expired or did not fit the byte bound when it is written again. The archive can still lack such a result. The last published seal sets a floor, and a rewrite copies every record above it. The floor is set before the server serves and rises only after a seal is published.

Restore keeps a result only if the restored tables hold its commit. Otherwise a repeat would report a write that the data does not have, and the cut that removed the commit has removed its result too. A repeat of a commit after the restore point is applied as a new request. Restore measures the window from the restore point. A backup without a commit owner is older than `commit_groups` and has no place for results, so restore asks for a new backup if it would have to keep one.

## Backup scope

BACKUP STREAM sends the full catalog in a single container, which ordinary offline restore accepts. It cannot select tables.
See the [backup stream protocol](../protocol/backup-stream.md#backup-stream) and [backup instructions](../BACKUP.md#download-a-backup).
Archive roll-forward takes a BACKUP TO directory.

## Crash points

- During a checkpoint: as without archiving; the segment is in `.chunkdb.feed/` or still live.
- After staging links, before their sync: the feed names are still there, and the next pass stages them again.
- During shipping: a temporary name is left; the next pass ships the file again and its copy replaces it.
- After shipping, before the record: the files are unlisted; the next pass finds them equal and lists them.
- After staging the record, before or after shipping it, and before `chain` names it: the start ships it again as equal, points `chain` at it, and the next record names it as predecessor; no fork.
- After the record, before staged removal: the next pass ships them again as equal and lists them again; a record may repeat a file.
- During retention: the record is gone first; its remaining files are listed by no record and never read.
- During a commit over several tables: the start settles its decision before any table opens and before the archiver starts, so no segment has a frame of an undecided commit.
- After some tables of a commit are sealed and before the record: the staged links stay, and the next record lists them. Until a seal covers the other tables, restore leaves the commit out.
- After staging the ID file, before the record: the next pass copies the results after the same floor again and drops a staged file with another name. None was shipped.
- After the record is staged and before the floor rises: the floor is lower than it could be, so the server keeps more results. Finishing the record ships its ID file again as equal and raises the floor.
- During a rewrite of `chunkdb.requests`: the old or the new file stays, and both hold every result above the floor.
- During revision restore, the claimed destination stays guarded through staging, rebinding and installation. A rerun replaces owned incomplete contents or finishes publication of the matching installed generation. Exact-seal restore uses guarded temporary-directory publication.
