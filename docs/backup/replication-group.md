# Back up and restore a replication group

A [replication group](../reference/server/replication-group.md) of three goes on when it loses one member. That needs no backup: [replace the lost member](../reference/server/replication-group.md#replace-a-lost-member), and the new one copies the data from the group. You need a backup when the group loses its majority or all members, or when somebody deletes data. A restore always makes a new group. It never brings a member back into the old one.

## Make backups

Back up one member. Every member has the whole data, so one backup is enough.

- Prefer a follower. On the leader the backup can delay writes for a short time.
- Choose one that is not behind. Run `SHOW REPLICATION GROUP` on the leader and compare `applied_index` in `progress` with `commit_index`.
- Send the statement to that member itself. The path belongs to the server that runs it.
- Keep backups away from the disks of the members, and keep more than one.

With `--backup-dir` on the member, write a directory and copy it to other storage. Or download a file, which needs no such flag.

```sh
chunk-cli --tls-ca ./group-ca.pem --timeout 1h --uri chunks://admin@b.example:4242/ "BACKUP TO 'monday'"
chunk-cli --tls-ca ./group-ca.pem --timeout 1h --uri chunks://admin@b.example:4242/ backup --stream monday.ckst
```

`--tls-ca` names the CA of the servers. Leave it out if the system trusts their certificates. `--timeout` is 5 seconds by default, which is too short for most backups. After a timeout:

- `BACKUP TO` goes on in the server. Wait until `SHOW CONNECTIONS` does not list it any more, then [check the directory](#check-a-backup). A new `BACKUP TO` gets `BUSY` until then, and it needs another name or a removed directory.
- `backup --stream` has saved nothing. Run it again with a longer limit.

The reply of `BACKUP TO` ends with `replication`, which has the group ID, the member and the term and index of the last log entry in the backup. All tables have the state after this entry. A transaction over several tables is in the backup completely or not at all.

**How often:** what the group takes after the last backup is lost with the group. Members cannot archive their WAL, so there is no restore to a point between two backups. Choose the interval by the amount of data that you can lose.

## Check a backup

```sh
chunkdb_restore --check /backups/monday
chunkdb_restore --check monday.ckst
```

`--check` runs all checks of a restore on a directory or a stream file and restores nothing. It exits with 0 for a sound backup and with 1 for a damaged or incomplete one. A stream is unpacked into the temporary directory for that, so set `TMPDIR` to one with enough space. The first line of the output says where the data is from, and a restore prints the same line:

```text
replication origin: copied from group=3a78d434c7124ad8a8baa1b094e8b041 term=4 index=18211
```

This line orders only backups that were taken from members of one group. It says nothing about the order of two groups. A standalone server that was restored from a member keeps the line of that copy, so its later backups show the same position although they have newer data.

From time to time restore a backup, start a [standalone server](../BACKUP.md#2-verify-and-restore) on the directory and read your data there.

## All members are lost

0. Look for the old data directories first, also on servers that do not start and on detached disks. One of them can have newer data than every backup. Start each member that still has its directory with its old flags. If a majority comes back, the group goes on and you need no restore. If fewer come back, follow [The majority is lost for good](#the-majority-is-lost-for-good).
1. Make sure that no old member runs or can start by itself. Move every old directory aside, for example with `mv ./member-a ./member-a.old`. Delete nothing until the new group has a second complete copy and a backup of its own.
2. Take the newest backup of the group: the one with the highest `term`, then the highest `index`. [Check](#check-a-backup) it.
3. Restore it on one server, into an absent or empty directory. Use one server only, because two servers with tables create no group.

   ```sh
   chunkdb_restore /backups/monday ./member-a
   ```

   The users and passwords are those of the backup. If nobody knows the password of an administrator any more, set one now. Later the directory belongs to a group, and the tool refuses it. [Set an administrator](../PASSWORD_RESET.md#set-an-administrator)

   ```sh
   chunkdb_admin --data-dir ./member-a set-administrator operator --password-file ./new.password
   ```

4. Start this server with `--replication-create` and the list of all servers. Make a new peer secret for the new group and give it to all of them. Keep clients away from all servers until step 8, for example with a firewall that lets only the members and you connect.

   ```sh
   (umask 077 && openssl rand -base64 32 > ./peer-secret)
   chunkdb_server --data-dir ./member-a --replication-create --replication-member a \
     --replication-endpoint chunks://a.example:4242/ \
     --replication-peers chunks://a.example:4242/,chunks://b.example:4242/,chunks://c.example:4242/ \
     --replication-peer-secret-file ./peer-secret --replication-peer-ca-file ./group-ca.pem \
     --listen-uri chunks://0.0.0.0:4242/ --tls-cert ./a.pem --tls-key ./a.key --backup-dir ./backups \
     --request-id-window-ms 86400000
   ```

   A server drops the results of [request IDs](../protocol/request-ids.md) that are older than `--request-id-window-ms`, 10 minutes by default. A repeat of such a request is then applied a second time. Set the flag on all members above the age of the backup, at most to 86400000, which is one day. Keep it until no client repeats a request from before the loss, and remove it with a later restart.

5. Start the others with empty directories, the same list and without `--replication-create`. The new group appears when all listed servers answer. Then they join it and copy the data.

   ```sh
   chunkdb_server --data-dir ./member-b --replication-member b \
     --replication-endpoint chunks://b.example:4242/ \
     --replication-peers chunks://a.example:4242/,chunks://b.example:4242/,chunks://c.example:4242/ \
     --replication-peer-secret-file ./peer-secret --replication-peer-ca-file ./group-ca.pem \
     --listen-uri chunks://0.0.0.0:4242/ --tls-cert ./b.pem --tls-key ./b.key --backup-dir ./backups \
     --request-id-window-ms 86400000
   ```

6. Follow the progress on `a`. The others have no users before their first copy.

   ```sh
   chunk-cli --tls-ca ./group-ca.pem --uri chunks://admin@a.example:4242/ "SHOW REPLICATION GROUP"
   ```

   - The `reason` `group_known` means that a server has seen the old group. Restart the servers that wait. If it stays, one of them had already asked the old group for a place and remembers that in its directory. Give that server an empty directory.
   - `b` and `c` get their votes by themselves once they have caught up. Wait until `failures_tolerated` is 1. Only the leader reports it. Another server can lead by then, and `leader_endpoint` names it.

7. Read your data and check that it is the state that you expect. Take a backup of the new group.
8. Let the clients in. Restart all of them first, because a client keeps the group ID and the genesis that it found at its first contact, and refuses the new group. Where a group ID is in a configuration, change it. Clients must also drop cached chunks and versions: new writes go on from the revisions of the backup, so a revision from the lost time can come again with other data, and a write with `IF VERSION` could then pass by mistake.

You can also start the restored directory without the replication flags. It is then a standalone server. A directory with [ranges of sharded tables](../storage-format/ranges.md) starts only as a new group, and that group answers no statement on these ranges, because they still belong to the old one.

## The majority is lost for good

If a lost member can come back with its disk, bring it back instead. With a majority the group goes on and loses nothing. While a majority is left, [replace the lost members](../reference/server/replication-group.md#replace-a-lost-member) instead, one after another. Without a majority the members that are left take no writes, but they still make backups.

1. Make sure that the lost servers are off and cannot start by themselves. Two old members of three are a majority, which would take writes beside the new group.
2. Back up every member that is left, with `BACKUP TO` or `backup --stream`.
3. Find the newest backup: the highest `term`, then the highest `index`. `BACKUP TO` has them in `replication` of its reply. A stream has no such reply, so compare the `replication origin:` lines that `chunkdb_restore --check` prints for each file.
4. Stop all members of the old group and keep them stopped. A restored server that finds an old member in its list creates no group.
5. Follow [All members are lost](#all-members-are-lost) from its step 1 on with this backup.

If a lost member returns with its disk before you let clients into the new group, stop the new group. Start the old members with their old directories and flags instead. That is why the old directories are only moved aside.

Such a backup has every write that this member knew to be committed. An acknowledged write can be missing if the lost members had it and this one had not heard of it yet.

## An old member comes back

It cannot join or change the new group. The new group has another ID and another genesis, so the members refuse each other, also with the same endpoints and the same peer secret. But an old member still answers reads with old data, and a majority of old members would take writes again. Stop it. To use the server again, move its directory aside and [let it join](../reference/server/replication-group.md#join-a-group).

## Bring back one table

`RESTORE TABLE` does not run in a group. Restore the backup into a standalone server, or only one table with [`chunkdb_restore --table`](one-table.md#offline), read the data there and write it to the group with your client.

```sh
chunkdb_restore --table world /backups/monday ./one-table
```

`--archive` is refused for the backup of a member. A standalone server from this backup can turn on [WAL archiving](point-in-time.md). Its own later backups then restore to a point in time.

## What a restored group has

| State | After the restore |
|---|---|
| Tables, schemas, revisions and commit times | As in the backup. New writes go on from there, so revisions of lost writes come again. |
| Users, passwords and rights | As in the backup. The administrator flags change nothing. |
| Indexes | Built again at the first start |
| Results of [request IDs](../protocol/request-ids.md) | Known up to the backup and within [`--request-id-window-ms`](../SERVER_FLAGS.md#transactions-and-change-feed), which all members need above the age of the backup. |
| Writes after the backup | Lost, with their request IDs. A repeat is applied as a new request. |
| Change feed positions | Each table has a new epoch. A watch from the old group gets `resync` with the old epoch and the revision of the backup, unless it stopped exactly there and the server can prove it. |
| Group ID, member identities and genesis | New. The restored directory records the old group as its origin. |
| Server flags, TLS files, peer secret | Not in a backup. Keep them elsewhere. |

See [If a backup or restore fails](failures.md).

[Back up and restore data](../BACKUP.md)
