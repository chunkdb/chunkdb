# WAL archive

With `--archive-dir` or `--archive-command`, checkpoints sync their images in every mode and keep WALs as sealed segments. The writer attempts an archive pass at startup, every `--archive-interval-ms`, and at clean shutdown. A pass samples a completed revision per table, syncs WALs, and checkpoints each chunk whose live WAL holds a change through that cut.

A published seal certifies that the sealed table's WAL through its recorded revision S is durable in segments listed by that record or earlier records in its chain.

WAL archive startup refuses tables with `shared_durability_log` because archive seals certify native WAL ranges. Keep shared durability off on tables that will be archived. [WAL archive flags](../SERVER_FLAGS.md#wal-archive)

With the `wal_archive_time` feature, a seal can certify a positive time bound B. The archive advances the table clock and checks for outstanding leases before sampling S. WAL frames above S have a commit time at or above B, including after a writer restart. The writer persists the time floor before staging the seal and checks it against the published chain and staged seals before reopening tables. A pass that finds an active lease can still seal the revision and report a zero time bound. Followers use zero because APPLY retains commit times from the primary.

Feed retention removes the originals only after the archiver has synced the staging links and their directory's parent, including after a failed sync on a previous pass.
The publisher checks each new segment's replay descriptor and required pinned image before retention may remove the feed files. A seal inventory cannot certify a staged segment whose replay base is missing or differs from its descriptor.
Before publishing a seal, the writer checks the staged WAL's epoch, chunk coordinates, complete frames, checksums and revision range. A damaged segment or a mismatch between the checked bytes and the shipment stops the pass and leaves the previous seal in effect. The failure repeats on every pass until the staged bytes are intact again. If no intact copy exists, restart without archiving to end the chain, then start a new chain and take a new backup.

A busy, fenced or otherwise unsealed table carries its last published position if available. A pending catalog recovery decision prevents a new seal until writer restart. Writes beyond the newest certified position and changes a dropped table made after its last seal have no archive durability guarantee.

A failed shipment leaves staged files on the writer for a later pass. The writer durably stages the seal before shipping and advances the chain only after successful shipment. With `--archive-command`, a successful command acknowledges durable storage at the destination. Startup with archiving resumes interrupted shipment on the same chain. Startup without archiving ends the chain. See [WAL archive flags](../SERVER_FLAGS.md#wal-archive).

The `wal_archive_bytes` statistic reports the archiver's latest complete observation of visible sealed WAL file lengths. The seal record determines the archived durability frontier. See [Table stats](../reference/chunks/table-stats.md#table-stats).
