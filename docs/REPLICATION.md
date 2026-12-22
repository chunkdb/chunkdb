# Operate a follower table

Chunkdb replicates individual tables asynchronously. A relay reads `WATCH table REPLICATION` on the primary and sends pushes to `APPLY` on a separate server. The follower serves reads and can be promoted manually. Primary write acknowledgements use the primary's local durability mode. See the [durability contract](durability/primary-loss.md#replication-and-loss-of-a-primary).

For a managed directory, [catch up a member](reference/server/replication-group.md#catch-up-before-serving-reads) from a trusted roster member using the source's committed term. A lagging member requests a snapshot automatically when the source has compacted its log. Use [running catch-up](reference/server/replication-group.md#keep-a-running-member-caught-up) for repeated transfers. Keep the [install guard and staging directory](reference/server/replication-group.md#recover-an-interrupted-transfer) intact after an interruption. Once the members hold the same cut, they can [elect a leader and change voters](reference/server/replication-group.md#elect-a-leader-and-change-voters).

A replication group can also take writes synchronously: the elected leader acknowledges a write once a majority of members has it durable, and another member takes over when it fails. [Take writes with a quorum](reference/server/replication-group.md#take-writes-with-a-quorum)

## Set up a follower

Use two running servers with separate data directories and exclusive writer access. Set the connection URIs for your servers. This example uses two loopback listeners and an administrator on each.

```sh
export PRIMARY_URI=chunk://admin@127.0.0.1:4242/
export FOLLOWER_URI=chunk://admin@127.0.0.1:4243/
```

Grant the separate REPLICATION right to the example administrator on each server.

```sh
chunk-cli --uri "$PRIMARY_URI" 'GRANT REPLICATION ON * TO admin'
chunk-cli --uri "$FOLLOWER_URI" 'GRANT REPLICATION ON * TO admin'
```

In a fresh administrator session, the grant appears under `server_rights` in SHOW USERS.

```cql docs-check
GRANT REPLICATION ON * TO admin
SHOW USERS
```

```output
OK
1)
  name = admin
  manages_users = true
  requires_channel_binding = false
  verifiers = 1
  grants:
    * = ADMIN
  server_rights = [REPLICATION]
```

On the primary, create the example table. Keep its schema unchanged and hold application writes until replication capture is open.

```cql docs-check
CREATE TABLE world (kind u8) CHUNK 2 x 2 WITH durability_mode = 'fsync-wal'
```

```output
OK
```

Create a follower with the same schema, geometry and primary epoch before the primary's first commit or schema change. Keep WAL archiving off on the follower server if it applies cross-table transactions. The follower's `var_max_chunk_bytes` must cover the primary's limit. Creating it requires ADMIN on the destination name, REPLICATION on `*` and the `feed_slots` feature. If that feature is disabled on the destination, enable it with `ENABLE FEATURE 'feed_slots'` as a server administrator.

```sh
epoch=$(chunk-cli --uri "$PRIMARY_URI" 'DESCRIBE world' | sed -n 's/^epoch = //p')
test -n "$epoch" &&
  chunk-cli --uri "$FOLLOWER_URI" "CREATE TABLE world (kind u8) CHUNK 2 x 2 WITH follower = '$epoch'"
```

Have the relay send `WATCH world REPLICATION` on a dedicated primary protocol connection with REPLICATION on `*`. The relay must use a separate follower connection with REPLICATION on `*`. Forward each `replication`, `schema`, `collect` and `compact` push and any `progress` push in order, as the original RESP3 bytes in the binary parameter of `APPLY $1`. Wait for `applied` or `skipped` before advancing the replay position. If your relay saves the next complete push from this primary as `push.resp`, send it to the matching follower with the CLI. The [loopback capture example](REPLICATION_CAPTURE.md) demonstrates the whole exchange on a separate, temporary pair of servers.

```sh
chunk-cli --uri "$FOLLOWER_URI" --in push.resp 'APPLY $1'
```

For a transaction that wrote several tables, each table's stream delivers one push with the same `txn` and `txn_tables`. The relay holds a stream at such a push until it has one for each listed epoch, then sends all of them to [APPLY GROUP $1 $2 ...](reference/feed/apply.md#apply-group). The followers take every part together. [APPLY CATALOG](reference/feed/apply.md#apply-catalog) handles table creation, moves and drops on a separate stream.

The relay must stop on `resync` or an APPLY error. Forwarding later data or progress after a gap can advance the follower's position past missing changes. After `OUTCOME_UNKNOWN`, recover the table or restart the follower server, then retry the same push. A group over several followers needs the restart. See [WATCH REPLICATION](reference/feed/watch-replication.md#watch-replication) and [APPLY](reference/feed/apply.md#apply). To look at the changes yourself, run an ordinary `chunk-cli --uri "$PRIMARY_URI" watch world`.

## Monitor lag

Set `CHUNKDB_URI` to each endpoint in turn. Use READ for DESCRIBE and MONITOR or server-wide ADMIN for SHOW STATUS and SHOW METRICS. Remove the output filters to see the full replies.

```sh docs-check-shell
chunk-cli --uri "$CHUNKDB_URI" 'DESCRIBE world' | sed -n '/^revision = /p'
chunk-cli --uri "$CHUNKDB_URI" 'SHOW STATUS' | sed -n '/^read_only = /p'
chunk-cli --uri "$CHUNKDB_URI" 'SHOW METRICS' | sed -n '/^chunkdb_table_fenced{table="world"}/p'
```

```output
revision = 0
read_only = false
chunkdb_table_fenced{table="world"} 0
```

Compare DESCRIBE's `revision` at matching `epoch` values. The gap is in revision units and can include unused revisions. Track the last successful data APPLY separately because a progress-only position can disappear after a restart. In SHOW STATUS check the table's `role`, `epoch`, `state` and `reason`, and check the separate `fenced` list for out-of-service tables. HELLO also reports the server's local role and `read_only` flag.

`chunkdb_table_fenced` reports table health. `chunkdb_table_feed_bytes` reports feed memory use and helps monitor pressure on retained history. Neither metric reports replica lag. Watch the relay for disconnects and `resync`, and use `chunkdb_up` from the [exporter](EXPORTER.md) to check endpoint reachability.

## Promote a follower

Stop writes to the former primary and fence it outside chunkdb, including after it restarts. Stop the incoming relay and compare the follower's applied revision with the last known primary position. Writes beyond the chosen cut can be absent after promotion. For a service using several tables, pause writes to the whole service and verify a common application cut before promoting each table.

On the follower, use table ADMIN outside a transaction. If `table_lineage` is disabled, a server administrator can run `ENABLE FEATURE 'table_lineage'`. Promotion needs space for a private table copy on the same filesystem.

```sh
chunk-cli --uri "$FOLLOWER_URI" 'PROMOTE TABLE world'
chunk-cli --uri "$FOLLOWER_URI" 'SHOW STATUS'
```

PROMOTE TABLE returns `table`, the new `epoch`, `parent_epoch` and `fork_revision`. Switch writes only after the new table serves as primary. Refresh chunk versions before conditional writes and establish new watch or slot positions for the new epoch. If promotion returns `OUTCOME_UNKNOWN stage=table_promotion`, run `RECOVER TABLE world` or restart the follower server, then check its role and epoch before deciding whether to retry.

## Resume or rebuild

After a disconnect, reconnect with `WATCH world REPLICATION AFTER epoch revision` using the follower's current epoch and last confirmed position. After a follower restart, read the recovered position with DESCRIBE. Continue applying in order if the source still has continuous capture from that position. A `resync` calls for a new baseline. It gives a source position and does not repair missing data.
A follower can retain changes that it applied durably from a `relaxed` primary which then lost them in a crash. If the recovered primary is authoritative, rebuild the follower from that state when the stream requires resync. See [Replication durability](durability/replication-watch.md).

To replace a lost follower, you can replay a complete, externally retained sequence of supported pushes for an epoch that started with an empty table. Create an empty follower with the matching schema and epoch, replay from the beginning, then resume the live feed from the last applied position if continuity is still available. Keep the replacement out of service until the positions and data have been checked.

A backup, including one rolled forward with the [WAL archive](backup/point-in-time.md), restores a writable table in a new epoch. Chunkdb has no backup-to-follower restore that preserves the source epoch and cut. If the needed history is missing, there is no supported same-epoch rebuild from the backup and archive alone. Use the restored table as a separate recovery copy and keep any returning former primary isolated from the promoted branch.
