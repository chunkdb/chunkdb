# Replication and loss of a primary

An asynchronous primary acknowledges writes using its local durability mode. If the primary or its storage is lost, a promoted follower retains the commits it received through its promotion cut. A successfully acknowledged primary write beyond that cut can be absent from the new primary, including in either fsync mode and after FLUSH WAL or COMMIT.

Manual promotion assumes the operator has fenced the former primary from writes. The directory guard selects the follower's applied cut under a new epoch. A crash before guard publication leaves the follower. Recovery checks the complete successor against the guard's sealed inventory and verifies its storage records before moving either directory. If an artifact is missing or has changed, recovery refuses to proceed and preserves the follower. A refused first move can leave the follower in place if the writer confirms both original paths and durably withdraws the guard. An unconfirmed publication or a failure opening the durable successor fences the table and returns `OUTCOME_UNKNOWN stage=table_promotion`. RECOVER TABLE or a writer restart settles a recoverable decision before the table serves again.

Synchronous quorum replication is planned. Its write acknowledgement will require the data and commit decision to be durable on a write quorum. An elected successor must preserve that committed entry, so an acknowledged write survives loss of the leader within the group's replica failure tolerance. Loss of a write quorum prevents a success reply. See [the failover design](../design/FAILOVER.md).

An unconfirmed promotion decision or move fences the affected name. Recovery of a guarded swap or promotion writes a fresh copy of any retained decision before continuing.
