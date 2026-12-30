# Replication group membership

The members of a replication group have the same tables, users and definitions. They elect a leader, which takes the writes and confirms each one after a majority has it. Every member serves reads and watches. A member that has fallen behind catches up by itself. [Run a replication group](../../REPLICATION_GROUP.md) has the shortest way to a group of three, and what to do when a server fails. This page explains each step. To replicate single tables of a standalone server, [operate a follower table](../../REPLICATION.md).

## Create a group

One command turns a data directory into a group with this server as its only member. The directory can be new, in use on a standalone server, or restored from a [backup](../../backup/replication-group.md). For a standalone server stop the writes of its clients, take a [backup](../../BACKUP.md), and then stop it and its read-only servers. There is no way back except a restore of that backup.

```sh
(umask 077 && openssl rand -base64 32 > ./peer-secret)
chunkdb_server --data-dir ./member-a --replication-create --replication-member a \
  --replication-endpoint chunks://a.example:4242/ --replication-peer-secret-file ./peer-secret \
  --listen-uri chunks://0.0.0.0:4242/ --tls-cert ./a.pem --tls-key ./a.key \
  --admin-user admin --admin-password-file ./admin-password
```

The server gives the group a random ID, elects itself and takes writes. A group of one has one copy of the data, and `SHOW REPLICATION GROUP` reports `failures_tolerated` 0. The same command serves every later start and changes nothing then. The administrator is needed only for a directory without users. For a member that exists, the data directory, the listener with its TLS files and the peer secret are enough.

The member ID uses the [table-name syntax](../../storage-format/directory-layout.md#directory-layout). The endpoint is a `chunks://` server URI of up to 255 bytes with the root path and no credentials. The other members connect to it, so route it to this member alone. It cannot change later. An IPv4 address and its IPv4-mapped IPv6 form count as the same host. The peer secret admits a server to the group and to all its data, so make it from random bytes and keep the file as safe as the data.

The first start enables the features `feature_activation`, `commit_groups`, `catalog_revision` and `table_lineage` where they are missing, and moves tables with the [shared durability log](../../storage-format/shared-durability-log.md) to native WAL. It first checks the directory and reads every table completely, and it refuses one with a follower table, a damaged table or a file that it cannot read. [Slots](../feed/slot-delivery.md#in-a-replication-group) keep their positions and their history. Those of a restored backup start at its cut, and their next watch starts with `resync`. A refused directory stays a standalone one, so correct the cause and start again. After that it reads all data twice more. Files at the top of the directory that chunkdb did not create, such as `lost+found` on a volume, are ignored. If the start is interrupted, run the same command again. Until the server logs `replication group created`, the directory can already be closed to a standalone server.

The port is closed while the directory is converted. For large tables that takes as long as three complete reads, and an interrupted conversion reads the data again. So hold a liveness check back until [`chunkdb-healthcheck started`](../../MONITORING.md#when-a-server-has-started) passes, or turn it off for this start. Otherwise it stops the server again and again. A termination signal takes effect when the conversion is done.

### Look for the group first

With `--replication-peers` a server asks the listed servers before it creates a group. Use the same list, the same peer secret and the same CA on all of them. The list can include the server itself.

```sh
chunkdb_server --data-dir ./member-a --replication-create --replication-member a \
  --replication-endpoint chunks://a.example:4242/ --replication-peers chunks://a.example:4242/,chunks://b.example:4242/ \
  --replication-peer-secret-file ./peer-secret --replication-peer-ca-file ./group-ca.pem \
  --listen-uri chunks://0.0.0.0:4242/ --tls-cert ./a.pem --tls-key ./a.key \
  --admin-user admin --admin-password-file ./admin-password
```

- If a listed server is in a group, this one creates none and [joins that group](#join-a-group). It stops with an error if its directory is not empty.
- If a listed server does not answer, this one waits.
- If a listed server without a group has seen one since its start, this one waits too. So a member that comes back without its volume makes no second group, as long as one listed server is still in the group or has seen it and was not restarted since. If that group is gone for good, restart the waiting servers. A server that already asked the group for a place remembers it in its directory. Give that one an empty directory.
- So a founder that starts again with an empty disk and `--replication-create` never makes a second group beside a listed server that says it is in one, and it waits while a listed server is silent. It knows nothing of a server that the list lacks, and without other servers in the list it creates a group at once. Always list every member.
- If all of them answer and none has a group, one of those with `--replication-create` creates it: the one with tables, else the lowest member ID. Two servers with tables create nothing.
- Without `--replication-create` a server only waits for a group that it can join.

While a server waits, it takes the logins of the users in its directory, or of the first administrator if there are none. It answers `PING` and `SHOW REPLICATION GROUP` and refuses every other statement, `BACKUP` included, with `replication_fenced`. `reason` and `detail` say what it waits for. It asks the others every second, and less often while the answers stay the same, down to every 16 seconds. A server that asks a group for a place goes on every second. [All reasons](../../protocol/replication-group.md#a-server-without-a-group)

`--replication-group` with the ID of an existing group protects a server from every other one. Such a server never creates a group.

## Join a group

Start a server with an empty directory, the group's peer secret and the endpoint of at least one member in `--replication-peers`. It finds the leader, becomes a learner and copies the leader's directory. The group goes on with its writes meanwhile.

```sh
chunkdb_server --data-dir ./member-b --replication-member b \
  --replication-endpoint chunks://b.example:4242/ --replication-peers chunks://a.example:4242/,chunks://b.example:4242/ \
  --replication-peer-secret-file ./peer-secret --replication-peer-ca-file ./group-ca.pem \
  --listen-uri chunks://0.0.0.0:4242/ --tls-cert ./b.pem --tls-key ./b.key
```

- The directory must hold nothing of chunkdb. The server refuses any other one and leaves it as it is. Files of the system, such as `lost+found`, do not matter.
- The users of the group come with the copy. Until then only the first administrator from the flags or the environment can log in, to read `SHOW REPLICATION GROUP`. All other statements get `replication_fenced`.
- The state is `joining` while the group admits the server, with a `reason` and a `detail`. Afterwards the `role` is `joining` until the copy is complete, and then `learner`.
- If the start is interrupted, run the same command again. The server goes on with the same identity, and the group never lists it twice.
- Leave space for the tables on the new server, and for a second copy of them on the leader.

A new member is a learner at first. The leader lists it in `learners` and shows in `progress` how far it is. It [gets a vote](#how-a-member-gets-its-vote) by itself once it has caught up. With `--replication-join-as learner` it stays without one until you give it one. Its entry in `learners` says which of the two it is: `wants_vote` is true while it waits for its vote.

A server that lost its disk starts again with the same flags and an empty directory. If it was a learner, the new identity takes its place after 2 seconds without contact. If it had a vote, the server waits with the reason `name_in_use`, because only you can know that the old member is lost. [Replace the lost member](#replace-a-lost-member) then.

The secret alone admits a server to the group and to all its data. Nobody without it can add a member, and a server that does not know it learns nothing about the group.

### How a member gets its vote

The leader gives a vote to each learner that wants one, has followed for 2 seconds without a break, and is at most 1,024 entries behind. Three servers that start together become three voters in one step.

- An even number of voters tolerates no more failures than the odd number below it. So a learner whose vote would make the number even waits up to 30 seconds for a second one. After that it gets its vote alone.
- While a voter is away or comes and goes, such a learner waits until that voter has followed for 2 seconds too, is removed or is replaced. The log of the leader says so once.
- The leader never takes a vote away by itself. A voter that is away stays a voter.

`SHOW REPLICATION GROUP` on the leader reports in `failures_tolerated` how many voters can fail now before writes stop. Wait until it is 1 before you rely on a group of three. A group of two needs both servers for every write.

## Replace a lost member

Do this when a voter will not come back with its data. The other voters must still be a majority. The lost member keeps its vote until the new one has a copy of the data, so the group never needs more members for a write than before.

With the same member ID: start a server with an empty directory and the flags of the lost one. It waits with the reason `name_in_use`, and the leader lists it in `joining`. Make sure that the old server does not run any more. Then send this to the leader:

```sql
ALTER REPLICATION GROUP REPLACE MEMBER 'c'
```

`OK` means that the new server has its place. It copies the data and then takes over the vote. Until then the leader shows it in `learners` with `replaces`. The leader refuses the statement with `member_alive` while it is in contact with the old member. To stop a replacement that is not complete, run `REMOVE MEMBER 'c'`. This removes the new server, and the old member keeps its vote.

With a new member ID: let a server join with `--replication-join-as learner`. When it has caught up, it takes the vote in one step. The old member can be lost or still run.

```sql
ALTER REPLICATION GROUP REPLACE MEMBER 'c' WITH 'd'
```

The old member leaves the group for good. If it comes back, it shows the role `removed`. Stop it. To use the machine again, give it an empty directory.

## Run the members

Members need to reach each other in both directions, each with the CA that verifies the endpoints of the others. Nothing between them may end TLS, because each login is bound to its connection. Never restore an older copy of the directory of a member or start two processes with the same directory or a copy of it. No read-only server can open the directory of a member, so stop one before the directory becomes a member.

Keep every `chunkdb.replication.*` file with the data directory, also after an interrupted start. A missing or damaged one prevents the start. Check the directory of a stopped member with `chunkdb_verify` if the start reports damage. The member drops the part of its log that it no longer needs by itself.

A learner or a member that has fallen too far behind copies the directory of the leader. The tables arrive in pieces of at most 1 MiB, each within 30 seconds. A copy that does not fit on the disk is refused. `copy` in `SHOW REPLICATION GROUP` says [how far it is](../../protocol/replication-group.md#progress-of-a-copy). If a copy fails, the server logs the error, keeps the pieces that arrived and tries again after a pause of one second, which doubles up to one minute. A failure after the new files begin to replace the old ones stops the server with exit status 1. Restart it to finish.

## Change voters

Use `SHOW REPLICATION GROUP` to locate the leader, then open a fresh session there. Wait for `role=leader` and `writes_fenced=false`. With ADMIN on `*`, give a learner that has caught up a vote at once, or remove a voter or a learner. Issue each change separately and wait for `OK` before the next.

```sql
ALTER REPLICATION GROUP ADD MEMBER 'd'
ALTER REPLICATION GROUP REMOVE MEMBER 'c'
```

Keep majorities of the old and the new voters reachable during the transition. The leader refuses a change with `would_lose_quorum` if the voters that are connected and at most 1,024 entries behind would be no majority of the new set. It does not remove itself. [Move the leadership](#move-the-leadership) first and send the statement to the new leader. A removed member leaves the list, shows `role` as `removed` once it reaches another member, and cannot return. Stop it, and do not start its directory again. A server that has not yet heard that the group admitted it asks again after its removal and gets a new place, so stop it before you remove it.

A script can decide from a list of members that changes meanwhile. End ADD, REMOVE or REPLACE with the `configuration_index` from SHOW, and the leader refuses the change with `configuration_changed` if the members are others by now. So a repeat after an unknown outcome does nothing twice.

```sql
ALTER REPLICATION GROUP REMOVE MEMBER 'c' AT CONFIGURATION 1841
```

## Move the leadership

Send this to the leader to let another voter lead, for example before work on its machine:

```sql
ALTER REPLICATION GROUP TRANSFER LEADERSHIP TO 'b'
```

Without `TO` the leader chooses the voter that has the most of the log. The reply names the new leader once a majority has elected it. Repeat the statement if the reply gets lost. A member that already leads answers with the same map.

- The leader waits for a running change of a table and for the writes on their way. New writes wait meanwhile. They are then refused with the name of the new leader and were not applied, so a client can send them again there. No acknowledged write is lost, and none is made twice.
- The other member must have a vote, be connected and be at most 1,024 entries behind.
- `transfer_failed` means that the old leader goes on. `CREATE INDEX` and slot watches end with `not_leader` when the leadership moves. Start them again on the new leader.

A leader that is to be replaced by another member hands over by itself before it loses its vote. [Reply and errors](../../protocol/replication-group.md#leadership-transfer)

## Restart the members one by one

Use this for an upgrade, new flags or work on a machine. A group of three takes writes all the time. For an upgrade replace the program between the stop and the start of each member. [Enable a feature](../tables/feature-activation.md#in-a-replication-group) of the new version only when every member runs it.

1. Find the leader and check that `failures_tolerated` is at least 1 with `SHOW REPLICATION GROUP`.
2. Stop a follower with SIGTERM, start it again, and wait until `failures_tolerated` on the leader is back at its old value. Do the same with every other follower.
3. Stop the leader with SIGTERM last. It hands over first and then stops. Its log says `another member leads, so this one can stop` with the new leader and the time that it took. To choose the next leader yourself, move the leadership before the stop.
4. Start it again and wait as before.

Stop no member while the leader has a change in [`pending_changes`](../../protocol/replication-group.md#changes-on-their-way) that is not `waiting`. Somebody else could be removing another voter, and both together can cost the majority.

You can go back to the old program as long as it knows what the log uses. Before the upgrade note `entry_version` and `known_features`. Before you go back, compare them with `log_entry_version` and `log_features` [on every member](../../protocol/replication-group.md#versions-of-the-members). Enable no feature from then until the first voter with the old program is connected, because the leader cannot know yet that it comes back with another program. Read `log_features` again at that moment, before you go on with the next member.

The leader waits up to [`--replication-handover-ms`](../../SERVER_FLAGS.md#replication-group) for the handover and stops in any case after that. The others then elect a leader as after a crash, 1 to 2 seconds after its last heartbeat. A second signal stops it at once. Give the process manager a longer limit than this flag, because the server still finishes its own work after the handover. These parts have no limit of their own:

- the sync of the tables at the end, which depends on the disk,
- a change of a table that the group has decided and that this member has begun, for example `COMPACT TOMBSTONES` of a large table,
- the switch to a copy of the leader's directory.

A scan for an index ends with the stop, and the next start makes the index. If the process manager kills the server meanwhile, nothing is lost. The next start applies the log again.

## Change the peer secret

A member logs in to the others with the first line of the file and accepts the first two lines. It reads the file again at each login, so no server needs a restart. Replace the file as a whole, with a rename on the same filesystem. Finish each step on all members before the next one.

1. Add the new secret as the second line.
2. Swap the two lines.
3. Remove the old secret, which is now the second line.

A step is complete when every member shows it. Run `SHOW REPLICATION GROUP` on each member as a user with ADMIN on `*`, and compare [`peer_secret_digests`](../../protocol/replication-group.md#digests-of-the-peer-secret): two digests after step 1, the same two in the other order after step 2, and only the new one after step 3. This also helps where a new file reaches a server with a delay, as a mounted secret does.

An open connection between two members stays open when the secret changes. To end every session that began with the old secret, restart the members one after another after step 3. If a member cannot read its file, its log says why, and the others cannot connect to it until the file is back. Users can still log in.

## Recover an interrupted transfer

Keep the data directory intact, including `chunkdb.replication.install`, `.chunkdb.lock/replication.stage` and `.chunkdb.lock/replication.trees`. Restart the same member with its usual flags. Startup discards uncommitted staging, finishes any guarded installation and replays committed entries before serving. Use `chunkdb_verify --data-dir /srv/chunkdb/member-b` on a stopped member to check the evidence. If it reports `replication_install_invalid`, preserve the files and investigate the damage. Removing the guard or copying another member's log can destroy the information needed to recover. [Managed directory log durability](../../durability/replication-group.md)

## Take writes with a quorum

Tables, their names, indexes, slots, users, grants and [features](../tables/feature-activation.md#in-a-replication-group) can change while the group runs, also by [`MIGRATE`](../migrations/migrate.md#in-a-replication-group). The way back to a standalone server is a [backup of a member](backup-and-restore.md#back-up-a-replication-group) and its restore.

Send writes, including area writes, `COPY`, `MOVE` and `SET CHUNKS`, to the leader, and `COMPACT TOMBSTONES`, `CREATE TABLE`, `ALTER TABLE`, `DROP TABLE`, `SWAP TABLES`, `MIGRATE`, `ENABLE FEATURE`, [index statements](../tables/secondary-indexes.md) and [user statements](../users/user-statements.md) too. Another member refuses them with the leader's ID and endpoint. Log in again after a leadership change. Use a write [ID](../../protocol/request-ids.md) where a repeat after an unknown outcome must not apply twice. [Errors](../../protocol/replication-group.md#synchronous-writes)

A [rename or a swap](../tables/table-names.md) takes effect on another member when that member applies it. Until then the member serves the tables under their old names. A watch of such a table ends there at the same change.

Reads on the leader see every write acknowledged before them. Reads and watches on other members see a committed prefix that can be older. To read your own writes there, log in with `positions=true` and put `AFTER POSITION` before the read. A leader that was cut off can serve older reads until it steps down. `AFTER LATEST` before a read excludes that. Positions show how fast the group writes to every user who asks for them. [Read positions](../../protocol/read-positions.md) Use an odd number of voters: a group of three keeps taking writes with one member away.

A member that missed more entries than [`--replication-log-retain-bytes`](../../SERVER_FLAGS.md) keeps shows `needs_snapshot` in the leader's `progress`. It then takes a copy of the leader's directory by itself. Leave space for a second copy of the tables on both servers. The member serves its old cut during the transfer, closes its tables to switch, and follows the log again. A retention bound above the volume of writes during one such transfer avoids a second round.

`CREATE USER`, `ALTER USER`, `DROP USER`, `GRANT` and `REVOKE` reach every member through the log, and open sessions notice them there as on a standalone server. Until a member has applied the change, a revoked right still works on it and a new password can fail. To be sure that a right is gone everywhere, compare `applied_index` of the members with `commit_index` of the leader. A member that takes a copy of the directory ends the sessions of a user whose password is new in it.

Do not replace `chunkdb.users` in the directory of a member. The log says which users the directory has, and a member with other users does not start.

`CREATE INDEX` builds the index on all members that follow the leader and answers when all of them are ready. A slow member makes the statement slower, and `CANCEL` or a statement timeout ends it. Writes and changes of other tables go on. Other changes of the same table are refused with `index_build_in_progress` until then. If one member cannot build the index, no member gets it, and the reply names that member. Read the cause in its log. A member that was away scans the table when it comes back, and it applies no later write until the scan ends.

`COMPACT TOMBSTONES` and changes of a table close that table on every member, one after another. `MIGRATE` closes all tables that it changes together. Other tables go on. A second statement of this kind, or a change of users, waits for the first one up to `--replication-quorum-timeout-ms` and then gets `no_quorum`.

A member whose disk is slower than the writes holds up the group if the majority needs it. Watch `applied_index` and `applied_durable_index` against `commit_index`.

## Inspect membership

Run `SHOW REPLICATION GROUP` with MONITOR or ADMIN on `*`. A standalone server returns only `state=standalone`, and one that looks for its group `state=waiting` or `state=joining` with the `reason`. A member reports `state=bootstrapped`, `writes_fenced` and the voters. Check `role`, `leader_id`, `term` and `voted_for` for election progress. A member with the role `joining` still copies its first directory and serves no data. Compare `last_index`, `commit_index` and `applied_index` for lag. The leader lists the other members in `progress` and reports in `failures_tolerated` how many more voters can fail before writes stop. Wait until it is at least 1 before you restart a member. The [metrics](metrics.md#replication-group) have the same values, with [dashboards, alerts and health checks](../../MONITORING.md). During a committed joint change, both `voters` and `incoming_voters` are populated, and the leader names every change that is not complete in `pending_changes`. [All fields and error reasons](../../protocol/replication-group.md)
