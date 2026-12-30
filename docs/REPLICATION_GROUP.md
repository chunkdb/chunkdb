# Run a replication group

A replication group is a set of servers with the same data. The members elect a leader. It takes the writes and confirms each one after a majority of the voters has it on disk. If the leader fails, the others elect another one within about two seconds, and no confirmed write is lost. Every member serves reads.

Use three servers. Such a group goes on when one of them is lost. Two servers tolerate no loss, and four no more than three.

This page has the steps. The [reference](reference/server/replication-group.md) explains each one, with its limits.

## Prepare

- Every server needs a name that the others and the clients can resolve, such as `a.example`, and a TLS certificate for this name from a CA that all servers trust. Nothing between the servers may end TLS.
- Make one secret for the group and copy it to every server. Whoever has it can read all data.
- Make a password for the first administrator. Only the first server needs the file.

```sh
(umask 077 && openssl rand -base64 32 > ./peer-secret)
(umask 077 && openssl rand -hex 16 > ./admin-password)
```

## Create three servers

Start the three servers, in any order. Each command has its own name, endpoint, certificate and directory. The list and the secret are the same on all of them. Only the first server gets `--replication-create` and the administrator.

```sh
chunkdb_server --data-dir ./member-a --replication-create --replication-member a \
  --replication-endpoint chunks://a.example:4242/ \
  --replication-peers chunks://a.example:4242/,chunks://b.example:4242/,chunks://c.example:4242/ \
  --replication-peer-secret-file ./peer-secret --replication-peer-ca-file ./group-ca.pem \
  --listen-uri chunks://0.0.0.0:4242/ --tls-cert ./a.pem --tls-key ./a.key \
  --admin-user admin --admin-password-file ./admin-password
```

```sh
chunkdb_server --data-dir ./member-b --replication-member b \
  --replication-endpoint chunks://b.example:4242/ \
  --replication-peers chunks://a.example:4242/,chunks://b.example:4242/,chunks://c.example:4242/ \
  --replication-peer-secret-file ./peer-secret --replication-peer-ca-file ./group-ca.pem \
  --listen-uri chunks://0.0.0.0:4242/ --tls-cert ./b.pem --tls-key ./b.key
```

Start `c` like `b`. The first server creates the group once all three answer. The others copy its data and get their votes by themselves. To bring the data of a server that you already use, stop the writes of its clients, take a [backup](BACKUP.md), stop the server, and start the first command on its directory. The other two directories must be empty.

Every later start of a server uses the same command.

## Check the group

```sh
export CHUNKDB_PASSWORD=$(cat ./admin-password)
chunk-cli --tls-ca ./group-ca.pem --uri chunks://admin@a.example:4242/ "SHOW REPLICATION GROUP"
```

| Field | What you want to see |
|---|---|
| `state` | `bootstrapped`. While a server has `waiting` or `joining`, only the administrator of its own flags can log in there. Without one, read its log. The line `waiting for the replication group` has the `reason` and the `detail` of [what it waits for](protocol/replication-group.md#a-server-without-a-group). |
| `role` | `leader` on one member, `follower` on the others |
| `voters` | All three members |
| `failures_tolerated` | 1. Only the leader reports it. Its address is in `leader_endpoint`. |

Rely on the group only when `failures_tolerated` is 1. Until the others have their votes, the first server alone has every confirmed write. [Metrics, alerts and health checks](MONITORING.md)

## Connect

Give a client the addresses of several members. The Go and Node.js clients and chunk-cli then find the leader and follow it.

```sh
chunk-cli --tls-ca ./group-ca.pem --managed \
  --uri chunks://admin@a.example:4242,b.example:4242,c.example:4242/ shell
```

Users, tables and all other definitions belong to the group, so create them once, on the leader. Send a write with an [ID](protocol/request-ids.md) if a repeat after a lost answer must not apply twice. A read on another member than the leader can be a moment behind. To see your own writes there, ask for [read positions](protocol/read-positions.md) and put `AFTER POSITION` before the read.

## Add a server

Start it with an empty directory, a new name and the list of the members, like `b` above. It joins, copies the data and gets a vote by itself. Add two at a time, because an even number of voters tolerates no more failures. [Join a group](reference/server/replication-group.md#join-a-group)

## Replace a lost server

1. Make sure that the old server does not run and will not come back.
2. Start a server with an empty directory and the command of the lost one. It waits, and `joining` in `SHOW REPLICATION GROUP` on the leader lists it. Its log has `waiting for the replication group` with `reason=name_in_use`.
3. Send this to the leader:

   ```sql
   ALTER REPLICATION GROUP REPLACE MEMBER 'c'
   ```

4. Wait until `failures_tolerated` has its old value, which is 1 for three voters. The group takes writes all the time.

If the new server has another name, or the old one still runs, start the new one with `--replication-join-as learner`, wait until the leader lists it in `learners`, and use [`REPLACE MEMBER 'c' WITH 'd'`](reference/server/replication-group.md#replace-a-lost-member). Without that flag it can get a vote of its own beside `c`. To take a member out without a successor, run [`REMOVE MEMBER 'c'`](reference/server/replication-group.md#change-voters).

## Restart or upgrade

Do one server at a time, the leader last. The group takes writes meanwhile.

1. Read `failures_tolerated` on the leader. It must be at least 1.
2. Stop a follower with SIGTERM. For an upgrade replace its program now. Start it, and wait until `failures_tolerated` has its old value again. Do the same with the next follower.
3. Stop the leader with SIGTERM. It hands over to another member first. For an upgrade replace its program now. Start it, and wait on the new leader until `failures_tolerated` has its old value.

Enable a [feature](reference/tables/feature-activation.md#in-a-replication-group) of the new version only when all members run it. After that the old program cannot open the data any more. [Details and limits of a planned stop](reference/server/replication-group.md#restart-the-members-one-by-one)

## Recover from the loss of the majority

Two of three servers are gone. The last one serves reads and makes backups, and refuses writes with `no_quorum` or `not_leader`.

- If one of the lost servers can come back with its disk, start it. The group goes on and loses nothing.
- If not, [make a new group from a backup of the last one](backup/replication-group.md#the-majority-is-lost-for-good). Confirmed writes can be missing then, because the last server can have been behind the other two.
- If all disks are lost, [restore the newest backup](backup/replication-group.md#all-members-are-lost). Make backups regularly, because a group cannot archive its WAL.

Never start two servers with copies of one directory, and never put an older copy of a directory back. Such a member could vote twice, and the group could lose confirmed writes.

## What a refusal means

| Reply | What to do |
|---|---|
| `INVALID_ARGUMENT reason=not_leader` | Nothing was changed. Send the statement to `leader_endpoint`. If it is empty, the members elect a leader. Ask again after a pause. |
| `INVALID_ARGUMENT reason=stale_term` | Nothing was changed. The leadership moved since your login. Log in again. |
| `INVALID_ARGUMENT reason=no_quorum` | Nothing was changed. The leader has no majority now, or another statement keeps the table. Repeat after a pause. If it lasts, look for members that are down. |
| `OUTCOME_UNKNOWN` | The write can be made or not. Repeat a write that has an ID. Otherwise read the data on the leader first. |
| `TIMEOUT reason=position_timeout` | This member does not have the position that `AFTER` asks for yet. Ask another member, or wait longer. |
| `INVALID_ARGUMENT reason=replication_fenced` | The statement is for a standalone server, the server is not a member yet, or this member failed. For the last case read its log and restart it. |
| `INVALID_ARGUMENT reason=would_lose_quorum` | The change of the members would stop all writes. Bring a voter back first. |
| `INVALID_ARGUMENT reason=member_alive` | The member that you replace still answers. Stop it, and repeat the statement. |
| `INVALID_ARGUMENT reason=no_replacement` | No server with this name asked to join in the last 10 seconds. Start it, and repeat the statement. |
| `INVALID_ARGUMENT reason=learner_behind` | The new server still copies the data. Wait until `needs_snapshot` is false for it in `progress` and its `matched_index` is near `commit_index`. |
| `INVALID_ARGUMENT reason=membership_pending` | Another change of the members or a handover is on its way. Repeat after a pause. |
| `INVALID_ARGUMENT reason=leader_removal` | The leader does not take itself out. [Move the leadership](reference/server/replication-group.md#move-the-leadership) first. |

The protocol page has every reason: [for writes and definitions](protocol/replication-group.md#synchronous-writes), [for changes of the members](protocol/replication-group.md#membership-writes) and [for a transfer](protocol/replication-group.md#leadership-transfer).
