# Manual promotion

Fence the former primary from writes and stop incoming replication before running `PROMOTE TABLE name`. The command requires ADMIN on the table, the `table_lineage` feature, an exclusive writer and a session outside a transaction. It promotes one table at its applied cut and leaves its name and grants in place. Allow free space for a private copy of that table on the same filesystem. Statements on the table wait during promotion. Changes to unrelated names can proceed while the copy is prepared and while the promoted table opens. Recovery checks the complete copy against the guard's inventory and preserves the follower if the check fails.

The new primary has a new epoch. Refresh conditional-write tokens, recreate any slots needed for the new stream, and resume a watch at the parent epoch's exact fork only while the feed can prove continuity. Existing watches end and transactions using the old table conflict. A former primary can rejoin after it has been rebuilt from the current branch as a follower. See [failover](../../design/FAILOVER.md) and [durability](../../durability/primary-loss.md#replication-and-loss-of-a-primary).

[Table reference index](../TABLES.md)
