# Manual promotion

`PROMOTE TABLE name` turns a follower table into a writable primary, starting from the last change the follower applied.

It requires ADMIN on the table, the `table_lineage` feature, a server started without `--read-only` and a session outside a transaction.

1. Fence the former primary from writes and stop incoming replication.
2. Leave free disk space for a private copy of the table on the same file system.
3. Run `PROMOTE TABLE name`. Statements on the table wait until it ends. The table keeps its name and grants.
4. Keep the former primary fenced if it returns.

The [reply](table-statements.md#returns) has the new epoch and the revision at which it starts.

The new primary has a new epoch. Existing watches end, and transactions that used the table conflict.
Refresh the versions you use in conditional writes, and create again any slots the new stream needs.
A watch can resume at the parent epoch's fork only while the feed can prove continuity. See [Resume or rebuild](../../REPLICATION.md#resume-or-rebuild).

If the copy fails its checks, the follower stays as it was. After `OUTCOME_UNKNOWN stage=table_promotion`, run RECOVER TABLE or restart the writer, then check the role and epoch in [SHOW STATUS](show-status.md).

The follower can miss writes the former primary acknowledged. See [Replication and loss of a primary](../../durability/primary-loss.md#replication-and-loss-of-a-primary).

[Table reference index](../TABLES.md)
