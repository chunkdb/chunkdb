# Replication and loss of a primary

Replication is asynchronous and per table. The primary replies without waiting for feed delivery or APPLY on any follower. A partition can interrupt replication while the primary continues to acknowledge writes.

| Successful operation on the primary | What survives on the primary's storage |
| --- | --- |
| Write in `relaxed` | A process crash can lose writes still in a WAL batch. Power loss can also lose written but unsynced changes. |
| Write in `fsync-wal` or `fsync-checkpoint` | The change survives process crash and power loss when the storage honors the required syncs. |
| COMMIT or FLUSH WAL | COMMIT makes its own writes durable. FLUSH WAL makes writes acknowledged before the barrier durable. These guarantees apply in every local mode. |

After primary loss, a promoted follower starts from its own applied cut. An acknowledged primary write that missed that cut can be absent from the new primary in every local mode, including after COMMIT or FLUSH WAL. A successful data APPLY is durable on the follower's storage in all modes. A progress-only APPLY advances the live position, which can move back after restart. Promotion records the actual cut, including any live progress at the time of promotion.

Table replication has no synchronous mode or automatic election. A replication group has [both](replication-group.md#synchronous-writes) for the writes of its whole directory. The operator must fence the former primary before promoting a follower. Promotion does not revoke the former primary's ability to take writes. See [Operate a follower table](../REPLICATION.md).

The directory guard selects the follower's applied cut under a new epoch. A crash before guard publication leaves the follower. Recovery checks the complete successor against the guard's sealed inventory and verifies its storage records before moving either directory. If an artifact is missing or has changed, recovery refuses to proceed and preserves the follower. A refused first move can leave the follower in place if the writer confirms both original paths and durably withdraws the guard. An unconfirmed publication or a failure opening the durable successor fences the table and returns `OUTCOME_UNKNOWN stage=table_promotion`. RECOVER TABLE or a writer restart settles a recoverable decision before the table serves again.

An unconfirmed promotion decision or move fences the affected name. Recovery of a guarded swap or promotion writes a fresh copy of any retained decision before continuing.
