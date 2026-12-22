# Conditional and transaction intents

Intents live under `.chunkdb.intents/`. Writers sync intent publication and removal in every durability mode.
Before either kind of writer publishes the first intent, a sync of the table directory must confirm the name `.chunkdb.intents`. A concurrent or interrupted creation can leave that name visible before the sync completes.
A conditional intent is named from its canonical WAL path relative to the table, with `/` replaced by `__`, plus `.rollback`. For example, `L_0_0__C_0_0.wal.rollback` names the WAL at `L_0_0/C_0_0.wal`.
Recovery, offline verification and feed archive scans require the table's coordinate dimensions, canonical signed decimal coordinates, and the large-chunk directory that owns those coordinates.
Its exact 16-byte record is `CKRB` (rollback) or `CKRC` (committed), pre-command WAL byte length `u64`, then CRC32 over the first 12 bytes. Recovery, conditional writes, read-only chunk snapshots, and disk-scanning feed replay use a bounded read and check that the record is exactly 16 bytes.
A transaction intent is `txn-<canonical nonzero decimal revision>.rollback` and has `40 + (8 * dims + 8) * count` bytes:

1. `CKTI`, format `u16` equal to 2, state `u8` (0 rollback, 1 committed), and table dimension count `u8`.
2. Table identity (16 bytes), transaction revision `u64`, and nonzero written-chunk count `u32`, admitted against the exact dimensional record extent during recovery.
3. Per chunk in strictly increasing coordinate order: each active coordinate `i64`, then pre-commit WAL byte length `u64`; zero means no preceding WAL.
4. CRC32 over all preceding bytes.

Before mutation, writers establish a durable baseline and publish the rollback intent.
If repair or a required sync of an earlier WAL batch fails while establishing that baseline, the command writes no new intent or frames and the table stays fenced until recovery.
If publication of a conditional rollback intent fails and durable cleanup cannot be confirmed, the writer fences the chunk under its lock. Recovery may still truncate the WAL to the intent's boundary.
Atomic synced replacement with a committed intent commits the operation.
Transactions always sync the new WAL frames before that replacement. Conditional chunk writes do so in synced modes.
A relaxed conditional chunk write may still hold the new frame in the WAL batch.
`SET CHUNK ... BLOCKS` uses this conditional intent path with IF and the ordinary WAL path without IF.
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
