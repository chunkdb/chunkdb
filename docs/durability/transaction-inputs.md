# Transaction inputs and writes

COMMIT locks the touched chunks in table epoch and coordinate order. It checks whole-chunk revisions and rebases block edits against each table's snapshot under those locks. A validation conflict applies nothing. DESCRIBE's snapshot revision adds no chunk dependency.

One write table uses its synced transaction intent. Multiple write tables share one synced directory decision. A durable rollback plan binds the table epochs, original bases, WAL prefixes and exact member frames before the first append. Each changed table has its own revision. All GROUP frames and their names are synced before the committed record replaces the plan. The writer then replaces each grouped WAL tail with its ordinary equivalent and syncs the replacements before retiring the decision. This lets checkpoints, feeds and backups consume native WALs.

The exclusive writer resolves an interrupted decision before opening any table. It checks every member before changing files. It rolls back a prepared group, or completes a committed group, including replacements already installed by an interrupted recovery. A damaged prefix, foreign table epoch or missing committed member stops startup. An uncertain decision or failed repair fences the participants until writer restart.

Outside a transaction, [area writes and SET CHUNKS](../reference/chunks/area-writes.md) use the same synced single-table intent and WAL recovery as COMMIT. The statement locks every target in coordinate order before evaluating conditions against current values. It prepares the reply and validates all changes before the commit decision. Recovery rolls back all member frames under a rollback intent or keeps all of them under a committed intent. One feed position covers the changed chunks.

COMMIT makes its own writes durable. Earlier relaxed writes that supplied inputs can still be lost. To preserve the inputs as well, coordinate with the input writers and run FLUSH WAL after their writes and before BEGIN, keeping the inputs stable until the snapshot is captured. Synced durability on the input tables also protects those writes.

COMMIT of a read-only transaction checks the snapshots it used. The writes it observed retain their original durability guarantees.

DROP TABLE, SWAP TABLES and RENAME TO wait for COMMIT's leases. If the catalog change wins admission first, a transaction that used the changed table conflicts at COMMIT. See [Transactions](../TRANSACTIONS.md).

<a name="commit-group-recovery-discovery"></a>
<a name="retained-id-ownership"></a>
<a name="joined-recovery-evidence"></a>
<a name="whole-group-recovery-plans"></a>

Startup refuses GROUP frames outside the synced directory decision, and RECOVER TABLE cannot settle a directory decision. Cross-table commits do not use the [commit-group owner](../storage-format/commit-group-owner.md#commit-group-owner), which stays INACTIVE. See the [group recovery design](../design/COMMIT_GROUP_RECOVERY.md) for how recovery evidence is checked.
