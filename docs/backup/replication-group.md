# Back up and restore a replication group

A [replication group](../reference/server/replication-group.md) of three goes on when it loses one member, and that member [comes back with an empty directory](../reference/server/replication-group.md#join-a-group). You need a backup when the group loses its majority or all members, or when somebody deletes data. A restore always makes a new group. It never brings a member back into the old one.

## Make backups

Back up one member with synchronous writes. Every member has the whole data, so one backup is enough.

- Prefer a follower. On the leader the backup can delay writes for a short time.
- Choose one that is not behind. Run `SHOW REPLICATION GROUP` on the leader and compare `applied_index` in `progress` with `commit_index`.
- Send the statement to that member itself. The path belongs to the server that runs it.
- Keep backups away from the disks of the members, and keep more than one.

With `--backup-dir` on the member, write a directory and copy it to other storage. Or download a file, which needs no such flag.

```sh
chunk-cli --uri chunks://admin@b.example:4242/ "BACKUP TO 'monday'"
chunk-cli --uri chunks://admin@b.example:4242/ backup --stream monday.ckst
```

The reply of `BACKUP TO` ends with `replication`, which has the group ID, the member and the term and index of the last log entry in the backup. All tables have the state after this entry. A transaction over several tables is in the backup completely or not at all.

**How often:** what the group takes after the last backup is lost with the group. Members cannot archive their WAL, so there is no restore to a point between two backups. Choose the interval by the amount of data that you can lose.

## Check a backup

```sh
chunkdb_verify --data-dir /backups/monday
chunkdb_restore /backups/monday ./check
```

`chunkdb_verify` reads every file and ends with `errors=0`. It also prints `replication_origin` with the group, term and index. A stream file has no check of its own, so restore it. `chunkdb_restore` checks both forms completely, refuses a damaged or incomplete one before it writes to the destination, and prints one line on success:

```text
replication origin: group=3a78d434c7124ad8a8baa1b094e8b041 term=4 index=18211
```

Start a [standalone server](../BACKUP.md#2-verify-and-restore) on the restored directory from time to time and read your data there.

## All members are lost

1. Take the newest backup of the group. In one group the highest `term`, then the highest `index`, is the newest.
2. Restore it on one server, into an absent or empty directory. Use one server only, because two servers with tables create no group.

   ```sh
   chunkdb_restore /backups/monday ./member-a
   ```

3. Start this server with `--replication-create` and the list of all servers. Make a new peer secret for the new group and give it to all of them.

   ```sh
   (umask 077 && openssl rand -base64 32 > ./peer-secret)
   chunkdb_server --data-dir ./member-a --replication-create --replication-member a \
     --replication-endpoint chunks://a.example:4242/ \
     --replication-peers chunks://a.example:4242/,chunks://b.example:4242/,chunks://c.example:4242/ \
     --replication-peer-secret-file ./peer-secret --replication-peer-ca-file ./group-ca.pem \
     --listen-uri chunks://0.0.0.0:4242/ --tls-cert ./a.pem --tls-key ./a.key --backup-dir ./backups
   ```

4. Start the others with empty directories, the same list and without `--replication-create`. The new group appears when all listed servers answer. Then they join it and copy the data. If `SHOW REPLICATION GROUP` gives the reason `group_known`, a server was running before the loss: restart it.

   ```sh
   chunkdb_server --data-dir ./member-b --replication-member b \
     --replication-endpoint chunks://b.example:4242/ \
     --replication-peers chunks://a.example:4242/,chunks://b.example:4242/,chunks://c.example:4242/ \
     --replication-peer-secret-file ./peer-secret --replication-peer-ca-file ./group-ca.pem \
     --listen-uri chunks://0.0.0.0:4242/ --tls-cert ./b.pem --tls-key ./b.key --backup-dir ./backups
   ```

5. On the leader, give each server a vote once its `role` is `learner`. Wait for `OK` before the next one, and then for `failures_tolerated` 1 in `SHOW REPLICATION GROUP`.

   ```sh
   chunk-cli --uri chunks://admin@a.example:4242/ "ALTER REPLICATION GROUP ADD MEMBER 'b'"
   chunk-cli --uri chunks://admin@a.example:4242/ "ALTER REPLICATION GROUP ADD MEMBER 'c'"
   ```

6. Give clients that name a group ID the new one. Take a backup of the new group.

You can also start the restored directory without the replication flags. It is then a standalone server.

## The majority is lost for good

If a lost member can come back with its disk, bring it back instead. With a majority the group goes on and loses nothing.

Otherwise the members that are left take no writes, but they still make backups.

1. Run `BACKUP TO` or `BACKUP STREAM` on every member that is left.
2. Compare `replication` in the replies. Take the backup with the highest `term`, then the highest `index`, and check it.
3. Stop all members of the old group and keep them stopped. A restored server that finds an old member in its list creates no group.
4. Follow the [steps for the loss of all members](#all-members-are-lost) with this backup. Use new or emptied directories, and keep the old ones until the new group has a backup.

Such a backup has every write that this member knew to be committed. An acknowledged write can be missing if the lost members had it and this one had not heard of it yet.

## An old member comes back

It cannot join or change the new group. The new group has another ID and another genesis, so the members refuse each other, also with the same endpoints and the same peer secret. But an old member still answers reads with old data, and a majority of old members would take writes again. Stop it. To use the server again, empty its directory and [let it join](../reference/server/replication-group.md#join-a-group).

## Bring back one table

`RESTORE TABLE` does not run in a group. Restore the backup into a standalone server, or only one table with [`chunkdb_restore --table`](one-table.md#offline), read the data there and write it to the group with your client.

```sh
chunkdb_restore --table world /backups/monday ./one-table
```

`--archive` is refused for the backup of a member. A standalone server from this backup can turn on [WAL archiving](point-in-time.md). Its own later backups then restore to a point in time.

## What a restored group has

| State | After the restore |
|---|---|
| Tables, schemas, revisions and commit times | As in the backup |
| Users, passwords and rights | As in the backup. The administrator flags change nothing. |
| Indexes | Built again at the first start |
| Results of [request IDs](../protocol/request-ids.md) | Known up to the backup and within [`--request-id-window-ms`](../SERVER_FLAGS.md#transactions-and-change-feed). Raise it for the first start if clients still repeat older requests. |
| Writes after the backup | Lost, with their request IDs. A repeat is applied as a new request. |
| Change feed positions | Each table has a new epoch. A watch from the old group gets `resync` with the old epoch and the revision of the backup, unless it stopped exactly there and the server can prove it. |
| Group ID, member identities and genesis | New. The restored directory records the old group as its origin. |
| Server flags, TLS files, peer secret | Not in a backup. Keep them elsewhere. |

See [If a backup or restore fails](failures.md).

[Back up and restore data](../BACKUP.md)
