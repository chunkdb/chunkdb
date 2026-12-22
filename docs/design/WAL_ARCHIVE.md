# WAL archive and point-in-time restore: design

A writer started with `--archive-dir <path>` or `--archive-command <cmd>` copies every sealed WAL segment of every table to an archive, with a retention bound (#149).
`chunkdb_restore <backup-directory> <target> --archive <path> --seal-ms <capture-ms>` rolls a BACKUP TO directory forward to a chosen seal. `--until-revision` restores one table through a chosen revision. `--until-time` restores a catalog or one table through a chosen WAL commit time.
See [Backup scope](#backup-scope) for the role of streamed backups.
The [backup design](BACKUP_DESIGN.md) defines cuts, pins and publication; [Feed slots and archives](../storage-format/feed-archives.md) defines segments and base descriptors.

## Terms

A segment is one chunk's WAL between two checkpoints: `C_<coordinates>.<first>-<last>.wal` with its `.base` descriptor, whose base revision is the image the WAL was written on.
A checkpoint seals the segment: it publishes the new image and renames the WAL into `.chunkdb.feed/`; a sealed segment never changes.
A pass is one run of the archiver over all tables; it ends with one seal record.
A table's seal point S in a record means: every frame of the table at or below S is in a segment listed by this record or an earlier one of its chain.
A sealed table's positive time bound B in a format-5 record certifies that every frame above S has a commit time at or above B.
A chain is the run of seal records of one data directory written while archiving stayed on; each record names its predecessor.
A random chain ID is persisted with the local session before its first seal.
Starting with archiving durably enables the existing directory feature `wal_archive`. An operator explicitly activates `wal_archive_time` through `ENABLE FEATURE` and restarts with archiving to publish time certificates. A writer without active time certification publishes format-4 seals and keeps zero time bounds.

## Sealing

Archiving makes every checkpoint take the archive path that feed slots use, so frames are never dropped with a WAL; checkpoints then sync their images in every mode.
Writes keep WAL prefix boundaries as they do for an active slot; without the archive flags the write path is unchanged.
A table needs the `feed_slots` feature, which new tables have; a writer refuses the archive flags for a table without it, for `--read-only` and for multi-process opening.

One archiver thread serves the server and runs a pass at start, every `--archive-interval-ms` (60000) and at clean shutdown. Per table, under a shared catalog lease:

1. If time certification is active and only the archiver's lease is present, raise the table clock to the maximum of the wall clock, the directory floor and the current table clock. A read-modify-write on the existing lease counter orders that advance before later acquisitions. If the count still shows one lease, all older writers have completed and S can be sampled as next revision minus one. Advance the directory floor to the resulting bound B. An overlapping lease leaves B at zero and the pass samples an ordinary revision cut. Followers always use zero because APPLY carries the primary's timestamps.
2. Wait until producers bounded at or below S finish, then seal the sampled revision. Time sampling leaves table admission open. It can contend on the shared lease counter and clock atomics and adds no locks or clock reads to requests.
3. Flush and sync the staged WAL batches up to S, as a slot synchronization does.
4. Checkpoint every chunk whose live WAL holds a frame at or below S; each such frame is now in a sealed segment.
5. Hard-link every sealed segment, its descriptor and any pinned base image not staged yet into `.chunkdb.archive/table.<epoch>/`. Sync that directory and its parent before feed retention can remove the `.chunkdb.feed/` names, including on retry.
6. Stage the table manifest when it changes. A new segment is linked only after its manifest is durable in the same directory, so a retry can check pending segments even after DROP TABLE.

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
The pass ships the required files, then publishes its seal record, then removes the staged files the record lists. A listed manifest stays while segments staged after the record are pending.
The writer syncs the record in `.chunkdb.archive/directory.<id>/`, ships it, then atomically replaces and syncs `.chunkdb.archive/chain`. Cleanup removes the listed dependencies, syncs surviving epoch directories and the catalog staging directory, and syncs the staging parent after removing empty directories. Only then does it unlink the staged record and sync its directory.
The staged record is the intent: a writer start that finds one ships the same bytes again (equal bytes count as shipped), points `chain` at it and removes it before its first pass, so a record published before a crash stays the predecessor of the next one.
Recovery validates the bound destination and the intent's dependencies before shipping the seal.
For `--archive-command` the exact command and its success acknowledgements bind the destination; the operator must keep that command pointed at the same archive for the lifetime of the chain.
`--archive-dir` creates an exclusive [owner-only](../storage-format/file-permissions.md) temporary file, streams and syncs its contents, renames it without replacing and syncs the directory. An existing file is compared byte for byte and synced along with its directory before it counts as shipped.
`--archive-command` runs through the system shell with `%p` the local path, `%f` the archive-relative name and `%%` a `%`; exit status 0 means shipped, and the command must accept a file it already shipped with equal bytes.
A failed pass is retried every interval; staged files stay in the data directory meanwhile, and SHOW STATUS shows `archive` with the error and the staged bytes.

`table.<epoch>/` holds segments, descriptors, pinned base images and manifests `table.<schema version>.<SHA-256>.manifest`. `directory.<data-directory id>/` holds `seal.<capture Unix ms, 20 digits>`, `users.<SHA-256>` and `migrations.<SHA-256>`.
A seal record holds the data-directory id, its capture time, its predecessor's capture time (zero at a chain start), the users and ledger file names, and each table's name, epoch, state, manifest, position when known and file inventory.
Every table of the catalog appears in every record, including idle, busy and fenced tables.
A record is published only after every file it names is durable in the archive.
From format 4 the publisher freezes the coverage digest of each seal, including the shipped inventory and the SHA-256 of each file. Serialization writes the recorded coverage and computes the transport CRC separately. A removed or moved member therefore fails coverage even if the record's CRC is valid. Exact-seal restore also accepts format-3 records before the first covered seal in the restored chain, using the CRCs and chunk boundaries recorded by those writers. Revision restore requires format 4 or newer from the backup anchor.
The local session records `CKA4` durably before the first covered seal can ship. A format-3 writer with either archive option refuses that session. Starting without archiving ends it.
Before staging an intent for a time-certified seal, the publisher syncs any advance of `.chunkdb.archive/time-floor`. The new chain pointer also records the floor, even if a later seal omits a table that helped establish it. Startup checks the floor against that published value and every staged certificate before opening tables. Every table opened or reopened in the chain starts at that floor.
`.chunkdb.archive/chain` holds the last published record's name; a writer start with archiving reads it as the predecessor after finishing a staged record, and a writer start without archiving, or an offline tool that changes table files, removes `.chunkdb.archive/` before any table opens, so the next record starts a new chain.
Two records naming the same predecessor are a fork, which only two writers of one copied data directory can make; restore refuses it.

## Retention

`--archive-retention-ms` (0, keep all) applies to `--archive-dir`; a command's destination keeps its own retention.
A pass takes k, the newest record captured before now minus the bound, and removes older records oldest first; it removes the pruned records before unlinking any segments or descriptors they list.
A segment or descriptor listed again by a kept record stays in the archive.
If protecting a table requires preserving a format-3 segment, keep its original seal until later coverage makes that segment unnecessary. The original seal identifies the replay rules for its files.
A busy, fenced or otherwise unsealed table keeps the history carried by its last published position; before pruning old records the newest seal re-lists its segments and descriptors that no remaining record would name.
Retention of other tables continues at their own seal positions.
A segment listed only by removed records has its last revision at or below k's seal point of its table, so no state at or after k needs it.
Files of tables absent from k go with the last record listing them; manifests, users and ledger files are small and stay, since a later record can name one again.
Restore requires the backup's recorded anchor to be present in its chain.
The archiver persists a deletion intent before pruning a seal, so a later pass can resume removal after a crash.

## Point-in-time restore

The restore reads the archive from a local path; with `--archive-command`, fetch the destination first.
`chunkdb_restore <backup-directory> <target> --archive <path> --seal-ms <capture-ms>` restores each sealed table to its revision in the selected seal.
Restore reports and omits a busy, fenced or otherwise unsealed table because the selected seal cannot certify its state at that cut; the message gives its last position when known and the fence reason when present.
Healthy tables still restore normally, and `chunkdb_verify --archive <path>` checks the stored records and referenced file inventory.

### Selection by revision or commit time

`--until-revision n` selects the sole table in the backup or takes its name there from `--table`. It follows the backed-up epoch through renames and restores only that table into a new catalog. The inclusive range runs from the backup cut to the highest compatible `sealed` entry. Reserved revisions without a frame still denote a prefix. A busy or fenced entry adds no coverage. A drop or epoch replacement ends coverage. A higher deletion floor ends coverage for a pre-compaction backup, and a follower's first decreasing sealed revision ends coverage for the earlier anchor. Earlier compatible seals still certify their cuts. Take a fresh backup to resume roll-forward after either boundary. R is the first compatible seal that certifies n. Its table name, manifest, users and ledger determine the restored catalog.

Revision restore verifies the ordered records from the exact backup anchor to the newest seal of that chain before selecting R. It verifies the selected epoch's listed files through R, including segments that overhang the requested cut. It verifies each pinned image against its descriptor, then reconstructs the archived state from that image, a retained-empty base or a never-written base. The join compares revision, WAL commit time, presence, values and chunk columns under the selected schema. This permits checkpoints re-encoded at the same revision after a schema change. At later joins restore checks the next descriptor base against the previous segment's result. All needed chunk chains are checked before appending archived frames. The append checks the source files again and takes whole frames. All members of a table transaction share the same revision. GROUP frames require directory admission and are refused while the restore path admits only INACTIVE commit owners.

Revision and time restore claim the destination with an operation-specific payload in the existing incomplete restore guard and keep the writer lock while they work. Restore creates each missing ancestor with a marker for the outstanding parent sync. It clears the marker after the parent sync, including on retry. The guard records native identities before the private staging child or any installed entry appears at the destination. A retry takes the same lock, moves each candidate into a private sibling directory and verifies its identity there before deleting it. A foreign replacement stops the retry and is preserved. Restore installs the catalog manifest last, syncs the installed names, then records the request and catalog identities in the installed guard. A matching retry can finish guard removal after archive retention prunes its source seals. A sync failure after guard removal reports an unknown outcome and preserves the files because a read-only opener may already hold the generation.

The chain from R back must reach the exact seal the directory backup recorded before taking its table cuts.
A seal timestamp selects a record, and the chain ID and predecessor links establish continuity even if the wall clock moves.
For exact-seal restore, each table of R is rebuilt from the backup when its epoch is there, or from empty when its epoch first appears after the backup with a manifest without lineage. A table restored by RESTORE TABLE after the backup needs a backup of that epoch.
Per chunk, the required segments must exist with their listed length, CRC and any recorded SHA-256. With format-4 or newer coverage throughout, the first segment must join the backed-up state and each later base must match the state at the previous segment's last revision. Format-3 exact-seal restore checks file integrity, epoch and revision continuity using the original descriptors.
Frames above the chunk's backup revision and at or below n are appended to the copied WAL, or to a new WAL for a chunk the backup lacks; the writer's first open replays them and finds new chunks by their files.
For revision restore, R seals under a lease using the captured manifest. Its schema history covers the data sealed with it. A schema change with no associated write can be reflected if it was captured in R.
Rebinding then gives the table a new epoch with lineage (old epoch, n) and a clock above n, as a restore at cut n; the output lists each table's epoch and n.

### Commit-time cuts

Time restore requires a backup recorded after a format-5 seal. `BACKUP TO` stores a capture-through time at least as high as its creation time, its anchor, the wall clock at the end of capture, and the observed table clocks and directory time floor. Restore raises that lower bound to cover any higher timestamps in the verified backup images, WAL or retained coordinate identities. This also covers an earlier write recovered from disk after a clock regression.

Select the catalog record R as the newest record captured at or before the requested Unix millisecond T. Use its names, users and ledger. The whole catalog is selected by default. `--table` selects one name as of R. Each selected table must be sealed at R and have a compatible certified cut at or after R with B greater than T. A zero bound adds no time coverage. A higher deletion floor ends coverage from the earlier backup for that epoch. Report the actual inclusive ranges when R or a time certificate is unavailable. An epoch first created after the backup can replay from empty as in exact-seal restore, and a restored epoch needs a backup of its own.

For each selected table, choose the first such certifying seal, then stop immediately before the lowest post-backup revision with a WAL frame whose commit time exceeds T. In the absence of such a frame, use the certifying seal's revision. This is the largest valid revision prefix. A later revision can have a lower timestamp after a write stamps before reserving its revision. File times play no part. Use the catalog seal's manifest unless an included frame needs a newer schema. In that case use a manifest for the exact required version from a seal through the certifier, or refuse the cut. Scan seal summaries one at a time, retaining seal identities, the selected catalog and terminal frontiers for the selected tables. Reopen the records for those tables' inventories and first certifying seals and check their coverage again. Verify the archive file inventories and joins for all selected tables before appending any WAL. Then publish the catalog under the same destination guard used for revision restore.

Transactions within a table have one revision and commit timestamp across their WAL frames and therefore stay whole. Followers lack a certified time bound because the archive does not receive a primary clock watermark. When cross-table groups are admitted to archive restore, their shared decision must lower the per-table cuts together if any participant lies beyond its cut.

A table manifest at the selected seal can precede write-tag activation even when a later time certificate covers a tagged frame at or before the restored cut. Restore validates the frame under the certifier's feature mask and enables `write_tags` in the restored catalog and its table manifests if the installed prefix needs it.

## Backup scope

BACKUP STREAM sends the full catalog in a single container, which ordinary offline restore accepts. Selecting tables with a TABLES clause is a proposal.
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
- During revision restore, the claimed destination stays guarded through staging, rebinding and installation. A rerun replaces owned incomplete contents or finishes publication of the matching installed generation. Exact-seal restore uses guarded temporary-directory publication.

## Checks

Crash tests stop the archiver at each point above, including between shipping the record and replacing `chain`, and check that a restart ships again, the chain has no fork and the archive still restores.
A restore test writes, backs up, then writes with ALTER, collection, transactions, CREATE and DROP TABLE, and compares a restore at a selected seal with the acknowledged state. Revision and time tests compare the restored state with the acknowledged writes at chosen cuts.
Damage tests remove a listed segment, break a chunk chain, restart without archiving, fork a chain, and start the archive after the backup.
The archive is off by default; a bench scenario with `--archive-dir` measures writes with archiving on.
