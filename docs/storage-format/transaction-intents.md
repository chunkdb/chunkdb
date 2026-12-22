# Conditional and transaction intents

## Cross-table decisions

An exclusive catalog writer serializes cross-table commits, and every commit with a [request ID](request-ids.md), through `chunkdb.transactions` at the data directory root. On first use the writer syncs a generation-one idle slot and its marker `chunkdb.transactions.owner` (the initial CKTC record) before reserving an ID. A missing slot with a marker or a missing marker after a reservation stops startup. The slot contains a 96-byte [CKTC counter](commit-group-owner.md), the last published transaction ID as a little-endian `u64` (initially zero), a phase byte, seven zero bytes, the transaction ID of the last record in `chunkdb.requests` as a `u64` (zero without one), an optional [CKGR decision](../design/COMMIT_GROUP_FORMAT.md), and a little-endian CRC32 over all preceding bytes. The directory and counter owner must match the catalog scope. Counter generation and exclusive ceiling advance together. A reservation can survive an abort.

1. Phase 1 reserves the ID immediately below the new ceiling. Its synced rollback plan names each write table by name and epoch, with its revision or zero for no change. Each changed chunk has a certified base and WAL prefix, an append boundary and the exact grouped frame digest. WAL frames carry the same random group ID, total member count and a zero-based ordinal in table epoch and coordinate order.
2. Phase 2 atomically replaces phase 1 after syncing all member appends. This commits the same CKGR. While holding the participant locks the writer replaces each WAL with its original prefix and the native frame, removing the final GROUP TLV and updating the header length and checksum. The [TXN TLV](wal-tlvs.md) with the reserved ID and the changed tables stays in the native frame. The frame body stays byte-identical.
3. Phase 0 contains only the counter, last committed ID, phase, padding, last retained request and checksum. It replaces the decision after every installation or rollback is durable, and after `chunkdb.requests` durably holds the result of a committed decision with a request ID. A one-table write without a request ID uses the table intent below and never reserves a directory ID. With one, the decision can name a single table, and its frames carry no TXN TLV. APPLY GROUP into several followers uses the same slot and an ID of the follower directory without a request ID, while the TXN TLV keeps the source ID.

Writer startup validates all names, epochs, revisions, bases, prefix certificates and surviving member frames before repair. Phase 1 restores every pre-append boundary, including an absent WAL at length zero. Phase 2 installs every remaining grouped frame. An already installed frame must reproduce the expected grouped digest when the reference is reattached. An invalid decision or missing committed member stops recovery. Both repairs can resume after interruption. A read-only opener can start beside the live writer that owns a pending decision: the snapshot generation of every changed table stays odd from before the first append until its native WALs are installed. If that writer stopped, the tables refuse read-only opening until a writer recovers them.

## Table intents

Intents live under `.chunkdb.intents/`. Writers sync intent publication and removal in every durability mode.
Before a transaction publishes the first intent, a sync of the table directory must confirm the name `.chunkdb.intents`. A concurrent or interrupted creation can leave that name visible before the sync completes.
A conditional intent is named from its canonical WAL path relative to the table, with `/` replaced by `__`, plus `.rollback`. For example, `L_0_0__C_0_0.wal.rollback` names the WAL at `L_0_0/C_0_0.wal`.
Recovery, offline verification and feed archive scans require the table's coordinate dimensions, canonical signed decimal coordinates, and the large-chunk directory that owns those coordinates.
Its exact 16-byte record is `CKRB` (rollback) or `CKRC` (committed), pre-command WAL byte length `u64`, then CRC32 over the first 12 bytes. Recovery, read-only chunk snapshots, and disk-scanning feed replay use a bounded read and check that the record is exactly 16 bytes.
A transaction intent is `txn-<canonical nonzero decimal revision>.rollback` and has `40 + (8 * dims + 8) * count` bytes:

1. `CKTI`, format `u16` equal to 2, state `u8` (0 rollback, 1 committed), and table dimension count `u8`.
2. Table identity (16 bytes), transaction revision `u64`, and nonzero written-chunk count `u32`, admitted against the exact dimensional record extent during recovery.
3. Per chunk in strictly increasing coordinate order: each active coordinate `i64`, then pre-commit WAL byte length `u64`; zero means no preceding WAL.
4. CRC32 over all preceding bytes.

Only transactions write intents. Before mutation, a transaction establishes a durable baseline and publishes its rollback intent.
If repair or a required sync of an earlier WAL batch fails while establishing that baseline, the command writes no new intent or frames and the table stays fenced until recovery.
Atomic synced replacement with a committed intent commits the transaction. It always syncs the new WAL frames before that replacement.
A conditional chunk write is one WAL frame and creates no file. The frame's checksums are its decision, because recovery applies a whole frame or none of it. [Conditional chunk writes](../design/PERSISTENCE.md#conditional-chunk-writes) covers each failure.
Conditional intents come from earlier builds. Writer recovery still resolves and removes them. Read-only snapshots, feed replay and offline verification still honor their boundaries. An earlier build can open a table whose conditional writes have no intents.
A changing block batch writes one existing-format WAL frame. The conditional frame contains the full payload and presence spans. An ordinary frame includes the spans that changed, or both on the first write.
Either path includes a variable-value replacement record when those values change and the message TLV when the batch publishes one.
If a transaction's committed intent is visible but its directory sync remains unconfirmed, the writer retains the intent and fences its changed chunks before giving up their locks. Recovery may still see the prior rollback intent.
Every changed transaction chunk uses the same revision and commit time.
The transaction's authorized snapshot vector, bookkeeping and chunk read dependencies are held in memory. When a transaction reads other tables and writes one, the intent and its WAL frames belong to the written table and contain only its written chunks.
For rebased block writes, existing SPAN, VAR_PUT and VAR_DEL records describe the changes from the locked current chunk. First-write chunk columns use the existing chunk-column record.
Read-only transactions use retained in-memory chunk states and create no transaction intent.
Recovery validates all transaction intents and each rollback member's complete retained prefix before changing any WAL.
Recovery counts are independent of current statement limits, and streamed shape, table context, coordinate order and CRC admission precedes complete-record allocation.
Overlapping rollback decisions for one coordinate must agree on the committed cut. A nonzero cut must end at the end of the WAL header or a complete valid frame. Writer recovery checks cuts before mutation, and disk-scanning feed replay checks every cut before returning any revisions.
It resolves conditional intents first, then transaction intents.
Before admitting writes, recovery syncs the existing intent directory even when it is empty. This makes an interrupted unlink durable so an old rollback cannot truncate a later WAL append. A failed sync prevents the table from opening for writes.

Rollback truncates or removes each WAL to its recorded boundary. A missing or shorter nonzero prefix is damage.
For a zero cut, recovery syncs the WAL directory if it exists before clearing the intent, including when a previous attempt already unlinked the WAL.
For a zero-cut conditional intent whose WAL directory is absent, the writer syncs that directory's parent before clearing the intent.
If the live WAL also has an archived name, recovery and disk-scanning feed replay refuse an archived extent past the rollback cut, including a zero cut.
Committed intents preserve WAL effects, including WALs subsequently checkpointed away; removal and directory sync finish recovery idempotently.
Failure repairing an uncommitted operation fences the affected store until recovery; post-commit cleanup does not turn a committed operation into a rejected one.
