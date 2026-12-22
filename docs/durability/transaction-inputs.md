# Transaction inputs and writes

A transaction may read several tables and write one. COMMIT validates recorded reads from other tables under shared chunk locks held through publication of the write table. DESCRIBE's snapshot revision adds no chunk read dependency. A validation conflict occurs before the writer publishes the intent covering its changed chunks.

COMMIT records a synced rollback intent before writing changes and a synced commit decision before publishing them.

COMMIT makes its own writes durable. Earlier relaxed writes that supplied inputs can still be lost. To preserve the inputs as well, coordinate with the input writers and run FLUSH WAL after their writes and before BEGIN, keeping the inputs stable until the snapshot is captured. Synced durability on the input tables also protects those writes.

COMMIT of a read-only transaction checks the snapshots it used. The writes it observed retain their original durability guarantees.

DROP TABLE, SWAP TABLES and RENAME TO wait for COMMIT's leases. If the catalog change wins admission first, a transaction that used the changed table conflicts at COMMIT. See [Transactions](../TRANSACTIONS.md).

<a name="commit-group-recovery-discovery"></a>
<a name="retained-id-ownership"></a>
<a name="joined-recovery-evidence"></a>
<a name="whole-group-recovery-plans"></a>

The [commit-group owner](../storage-format/commit-group-owner.md#commit-group-owner) remains INACTIVE. Startup and RECOVER TABLE refuse unresolved GROUP frames. See the [group recovery design](../design/COMMIT_GROUP_RECOVERY.md) for how recovery evidence is checked.
