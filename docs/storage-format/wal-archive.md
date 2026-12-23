# WAL archive

With `--archive-dir` or `--archive-command`, `data_dir/.chunkdb.archive/` holds the files waiting to be shipped, the chain file, the time floor and the last published catalog snapshot. See the [design](../design/WAL_ARCHIVE.md).
Each pass hard-links every sealed segment of `.chunkdb.feed/`, its `.base` descriptor and its pinned `.chk` image if the descriptor requires one into `table.<epoch hex32>/`. It checks the required files and syncs the links before slot retention may remove the `.chunkdb.feed/` names.
The writer stages `table.<schema version>.<SHA-256>.manifest` there when the manifest changes or a pending segment needs it for validation. It stages a changed users file and migrations ledger in `directory.<data-directory id hex32>/` as `users.<SHA-256>` and `migrations.<SHA-256>`, with each digest encoded as 64 lowercase hex digits. After it has sealed the tables, it stages the [request ID results](request-ids.md#wal-archive) that no published seal has as `requests.<SHA-256>` in the same directory.
Archive files keep the same relative names and are written once: `--archive-dir` copies to `.<name>.copy`, syncs it, renames it without replacing and syncs the directory.
An existing file counts as shipped after a byte-for-byte comparison and a sync of the file and its directory.

After shipping a pass's files except the ID file, the pass writes its seal record `directory.<id>/seal.<capture Unix ms, 20 digits>` to staging with file and directory sync, ships the ID file and then the record, atomically replaces `chain`, and then removes the staged record and the staged files it lists.
A writer start with archiving first ships a staged record again, points `chain` at it and removes it; a writer start without archiving removes `.chunkdb.archive/` before tables open.
Offline quarantine durably removes `.chunkdb.archive/` before removing live chunk files.
A start also removes staged entries it does not recognize and names starting with `.` or containing `.tmp.`.

A seal record:

1. `CKAS`, format `u16` = 6, flags `u16` (`0x1` time bounds certified), data-directory id (16 bytes), capture time in Unix ms `u64`, predecessor's capture time `u64` (zero at a chain start, else below the capture time), and nonzero chain ID (16 bytes).
2. Users file name and ledger file name, each length `u8` and name, empty when absent; table count `u32`.
3. Per table: state `u8` (`0` unsealed, `1` sealed, `2` busy, `3` fenced, `4` detached), flags `u8` (`0x1` position present), name length `u8` and name (empty for detached files), epoch (16 bytes), revision `u64` and time bound in Unix ms `u64` (both zero without `0x1`), schema version `u64`, manifest name length `u8` and name, fence reason length `u8` and text, file count `u32`, the file entries, then the retained deletion floor `u64`. A newly sealed table records its current floor. Other entries write zero.
4. Per file: name length `u16` and name, length `u64`, CRC32 of the whole file `u32`, then SHA-256 of the whole file (32 bytes).
5. Section count `u32`, then per section: type `u16`, flags `u16`, length `u32` and that many bytes. Flag `0x1` marks a section that a reader must understand.
6. The publisher records a 32-byte SHA-256 coverage digest over the preceding bytes, followed by a CRC32 over the record including the coverage digest. This covers the listed file digests, the sections and the predecessor's capture time. A reader checks both values.

A reader refuses other formats, unknown record flags, unknown section flags and an unknown section with flag `0x1`. It skips an unknown section without that flag. A new field goes into a new section.

Section 1, `commits`, is required and appears exactly once with flag `0x1`:

| Field | Meaning |
|---|---|
| `last_txn` `u64` | The last transaction of the directory when the pass captured the catalog, zero before the first. A table sealed in this record has every commit through it that names the table. A table that such a commit names and that this record does not list was dropped before the capture, unless the record has a fenced name without an epoch. Commits applied to follower tables carry the transactions of their source, so this does not hold for them. |
| `request_txn` `u64` | The transaction of the newest request ID result in the ID files of this chain through this record, zero while there is none. |
| `request_window_ms` `u64`, `request_max_bytes` `u64` | The limits for request ID results in force on the server. |
| ID files | File count `u32`, then file entries as in 4. Each name is `requests.<SHA-256>` of the file in `directory.<id>/`. A list needs a nonzero `request_txn`. |

Neither transaction falls within a chain. `request_txn` rises only in a record that lists an ID file, and it is the last transaction in that file. It can be above `last_txn`, because the pass reads the results after it captured the catalog.

A table name and a known epoch each appear at most once; after a failed rename, a second fenced name for the same epoch carries no epoch, position or file list.
A record is at most 1 GiB and names at most 1,048,576 tables and 16,777,216 files per table. Metadata names use their exact writer spelling and bind to the file bytes by SHA-256. A table inventory accepts canonical WAL segment names, base descriptor names, pinned image names (`C_<coordinates>.<first>.chk`) and content-named table manifests. For every segment, restore requires its pinned image if the descriptor specifies an image base. The image must match the descriptor's identity, length and SHA-256.
The fence reason is present only for fenced tables and may not contain NUL, CR or LF; an unknown epoch is all zero and is allowed only for a fenced name with no manifest or files.
A missing manifest has schema version zero and no position; a sealed table always has a position, while an unsealed, busy or fenced table may carry its last published position and the manifest for that position.
A sealed table's revision S means every frame at or below it is in a segment listed by this record or an earlier one of its chain. Retention can also re-list an older segment in a later record.
Flag `0x1` of the record gives a positive time bound B in a sealed entry its certified meaning. Every later frame of that table has a commit time at or above B. Zero means the seal carries revision coverage only. Followers always use zero. Time bounds of a record without the flag are insufficient for timestamp restore.
`chain` starts with `CKAC`, format `u16`, zero `u16`, data-directory id, and the last published record's nonzero capture time `u64`. Format 1 ends with CRC32 over the first 32 bytes. Format 2 is 44 bytes and inserts the nonzero published time floor `u64` before the CRC32. The checksum covers every preceding byte. The writer uses format 2 when publishing a seal with certified time bounds.
`session` binds the chain ID (16 bytes) to the ASCII `destination.<SHA-256>` name of the canonical destination path or exact shell command with its mode, followed by the number of destination parent directory syncs as `u32`, the four bytes `CKA6`, and a CRC32 over the preceding bytes. A session with `CKA4` or without a tag belongs to an older seal format. The writer then removes `.chunkdb.archive/`, the session last, and starts a new chain, which needs a new backup.
A pass publishes the first seal of a chain only if the destination directory holds no seal of another format, because restore reads every seal there. With `--archive-command` the writer cannot check this.
`retention` is a local CKBP version 1 record. Its paths name seals, segments, descriptors, pinned images and ID files awaiting removal in the bound destination. It records no tables and stores zero lengths and checksums.
`time-floor` is local to the chain. Its 16 bytes are `CKVR`, a nonzero Unix millisecond floor `u64`, and a CRC32 `u32` over the first 12 bytes. The writer syncs the floor before staging any seal that relies on it. A continuing time archive refuses startup if the file is missing or damaged, or if the floor is below the published chain floor or a staged seal's bound.
Starting with archiving enables directory incompatibility bit `0x800` (`wal_archive`). `ENABLE FEATURE 'wal_archive_time'` sets directory bit `0x4000`. A subsequent start with archiving uses time certificates. Both bits remain set when the current chain ends.
`last` is a local seal record with the file lists, the ID files, the deletion floors and the detached entries omitted. Time restore requires certified time bounds from the backup anchor on. Revision and time selection also check the subsequent seal records of that chain.

Retention takes k, the newest record in the current chain captured before the new seal's capture time minus `--archive-retention-ms`, and considers earlier records oldest first.
If an older segment still needs protection for an unavailable table or an epoch present only in the newest catalog, the new record re-lists its segment, descriptor and pinned image when listed before the older record can be pruned.
For a table sealed both at k and now, an older record containing a segment above k's seal point still holds the pruning boundary.
Retention durably removes pruned records before removing segments, descriptors, pinned images and ID files listed by no kept record. Manifests, users and ledger files stay.
No record re-lists an older ID file. A backup holds the results that were live at its own cut, and it can be restored only while the seal that it names is kept.
