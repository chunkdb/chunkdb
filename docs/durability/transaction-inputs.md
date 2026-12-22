# Transaction inputs and writes

COMMIT locks the touched chunks in table epoch and coordinate order. It checks whole-chunk revisions and rebases block edits against each table's snapshot under those locks. A validation conflict applies nothing. DESCRIBE's snapshot revision adds no chunk dependency.

One write table uses its synced transaction intent. Multiple write tables share one synced directory decision. A durable rollback plan binds the table epochs, original bases, WAL prefixes and exact member frames before the first append. Each changed table has its own revision. All GROUP frames and their names are synced before the committed record replaces the plan. The writer then replaces each grouped WAL tail with its ordinary equivalent and syncs the replacements before retiring the decision. This lets checkpoints, feeds and backups consume native WALs. The retained journal owner stays INACTIVE.

The exclusive writer resolves an interrupted decision before opening any table. It checks every member before changing files. It rolls back a prepared group, or completes a committed group, including replacements already installed by an interrupted recovery. A damaged prefix, foreign table epoch or missing committed member stops startup. An uncertain decision or failed repair fences the participants until writer restart.

Outside a transaction, [area writes and SET CHUNKS](../reference/chunks/area-writes.md) use the same synced single-table intent and WAL recovery as COMMIT. The statement locks every target in coordinate order before evaluating conditions against current values. It prepares the reply and validates all changes before the commit decision. Recovery rolls back all member frames under a rollback intent or keeps all of them under a committed intent. One feed position covers the changed chunks.

COMMIT makes its own writes durable. Earlier relaxed writes that supplied inputs can still be lost. To preserve the inputs as well, coordinate with the input writers and run FLUSH WAL after their writes and before BEGIN, keeping the inputs stable until the snapshot is captured. Synced durability on the input tables also protects those writes.

COMMIT of a read-only transaction checks the snapshots it used. The writes it observed retain their original durability guarantees.

DROP TABLE, SWAP TABLES and RENAME TO wait for COMMIT's leases. If the catalog change wins admission first, a transaction that used the changed table conflicts at COMMIT. See [Transactions](../TRANSACTIONS.md).

## Commit-group recovery discovery

Internal discovery checks the selected journal and matches live WAL frames against directory decisions without changing either. It checks the full journal and WAL bytes around the scan, including interrupted tails. A same-length rewrite with an unchanged modification time invalidates the observation. Changed input bytes, ambiguous later framing, or a scratch I/O failure stop discovery. Journal certification covers journal bytes. Whole-group durability and repair also require evidence from the member artifacts. See [Group recovery design](../design/COMMIT_GROUP_RECOVERY.md#first-use-and-complete-discovery).

When a damaged length leaves the next boundary uncertain, discovery checks the disputed bytes for complete later records. It requires checksum evidence to disregard a journal record within a claimed tag. A WAL frame with a complete checked body and a matching partial trailer can still be an interrupted append. If later-record checks exhaust their byte budget, discovery fails before repair. See [Live-WAL recovery](../storage-format/wal-recovery.md) and [Commit group owner](../storage-format/commit-group-owner.md).

Native proof checking requires a certified pre-group WAL prefix to end at a complete frame boundary or at the end of the checked file header. A torn suffix above that boundary can coexist with a valid certificate. A WAL shorter than the certificate fails the proof.
An empty rollback anchor requires a checked coordinate inventory and an absent canonical image. A retained deletion supplies its original producing identity through the committed coordinate-log cut. Unpublished index bytes confer no durability.
Observation lookup binds selected metadata under the ACTIVE owner to the certified journal decision or the exact decision preserved by a selected seal. Native verification checks an exact image, an owned retained deletion, or an exact WAL prefix replayed over its checked base. Journal-backed observations can depend on earlier groups with exact live changed members across managed tables. Nonzero transaction IDs require a selected counter reservation with a higher exclusive ceiling. A missing or changed counter, unreserved ID, or conflicting or unsupported selected group source refuses the proof.

Dependency verification replays each required coordinate once in addition to the capsule's own replay. An unproven member or prefix cut refuses the observation. Complete relaxed groups can supply recovered state. A certified synced decision or receipt can rely on a relaxed group only if the prerequisite has an earlier certified receipt. A seal supplies the original membership for point verification. Grouped WAL replay for a sealed observation still needs dependency-order evidence. See [Native rollback and observation proofs](../design/COMMIT_GROUP_RECOVERY.md#relaxed-anchors-and-dependency-settlement).

An internal checkpoint point check binds a selected coverage leaf to its native base and committed coordinate history. A forgotten state also requires the current inventory to retain the certified deletion floor. The directory checkpoint preflight verifies all selected bases and matches covered-member and producer links in both directions. It accepts a complete checkpoint coverage claim only when each nonzero member has an exact matching checkpoint proof. See [Checked coverage objects](../design/COMMIT_GROUP_RECOVERY.md#checked-coverage-objects).

## Retained-ID ownership

The internal checkpoint preflight verifies both directions between the selected CKID inventory and retained-ID owner edges. For either decision source, any matching certified journal decision must end within the ID replay cut, and the last certified decision for the key through that cut, if present, must name the entry's group. A journal-sourced selection must also fall within the reference replay cut. If only a seal supplies the decision, the ID requires checked checkpoint coverage for every nonzero member. The preflight rechecks the selected inventory's native binding and makes no file changes. See [Retained-ID ownership](../storage-format/commit-group-owner.md#retained-id-ownership).

## Joined recovery evidence

Internal recovery joins selected CKID records, checkpoint, rollback and feed proofs, required observation capsules and transition participants to the same table and WAL scan. History-only epochs use their original checked schema and artifact witnesses. The scan checks certified rollback boundaries, rejects image anchors superseded by committed empty boundaries, and checks earlier certified journal durability for dependencies that require it.

## Whole-group recovery plans

An internal plan selects whole-group outcomes before delivering replay decisions or rollback cuts. Relaxed loss can discard an incomplete group and all groups that depend on its discarded WAL suffix. A short observation WAL can cause such a loss once its surviving prefix passes validation. Damage or a cut that would remove a protected result or a certified prefix refuses the entire plan. A cut also refuses when the durable base reaches the revision of the first complete frame the cut would remove. A seal without a matching certified decision requires complete checkpoint coverage, and a checked result-only no-op can complete without a WAL member. The planner checks retained prefixes and revalidates the joined native inputs before returning. Startup refuses GROUP frames outside the synced directory decision. RECOVER TABLE cannot settle a directory decision. See [Recovery inputs](../design/COMMIT_GROUP_COORDINATOR.md#recovery-inputs).
