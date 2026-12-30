# Replication group protocol

`SHOW REPLICATION GROUP` requires MONITOR or ADMIN on `*`. Its reply is a map. These are all the fields for each state.

| State | Fields |
|---|---|
| `standalone` | `state` only |
| `waiting`, `joining` | `state`, `writes_fenced`, which is true, `member_id`, `endpoint`, `reason` and `detail`. See [A server without a group](#a-server-without-a-group) |
| `bootstrapped` | A member of a group. `state`, the boolean `writes_fenced`, `group_id`, `member_id`, `identity`, `genesis`, unsigned `configuration_index`, the arrays `voters`, `incoming_voters` and `learners`, unsigned `commit_term` and `commit_index`, and the [election fields](#election-fields) |

`state` and the identity fields are bulk strings. `group_id` and `identity` are 32 lowercase hexadecimal digits, and `genesis` is 64. Each entry in the three arrays of members is a map with bulk strings `member_id`, `identity` and `endpoint`, in ascending member-ID order. A member that takes the vote of another one also has `replaces` with the identity of that voter. An entry in `learners` also has the boolean `wants_vote`: true for a learner that gets a vote by itself once it has caught up, also as a replacement, and false for one that stays a learner until a statement gives it a vote. Every member reports it. The [identity](../storage-format/replication-membership.md) belongs to one data directory for good. A member with a new disk has a new identity, also under the old member ID.

`configuration_index` is the index of the last committed log entry that changed the members, or 1 for the member that created the group. A client that keeps a list of the members replaces it when this number rises and ignores a lower one.

`term` is the persisted local term. It can be ahead of `commit_term`, which identifies the last committed log entry. The arrays reflect the committed configuration. During a joint change, `voters` is the old set and `incoming_voters` the proposed set. Otherwise `incoming_voters` is empty.

A member appends `quorum_failover` to its final HELLO `features` array and adds `replication.group` with the state, `writes_fenced`, identity fields, `configuration_index`, `term`, `role`, `leader_id` and `leader_endpoint` from SHOW. The server binds the session to this term.

## Election fields

| Election field | Meaning |
|---|---|
| `role` | Bulk string `follower`, `candidate`, `leader`, `learner`, `joining`, `removed` or `fenced`. `joining` is a learner that has no copy of the leader's directory yet. Voting eligibility uses the latest durable configuration, including a pending change. `removed` means that this log or another member says that the group took this member out. It starts no election any more. `fenced` means that this member failed and needs a restart. It takes no part in the group until then. A learner cannot campaign, and a candidate counts its vote only after its log admits it as a voter. |
| `leader_id`, `leader_endpoint` | Advisory member ID and registered URI, empty while unknown. A leader that has handed over names the member that it asked, until it knows who was elected. |
| `writes_fenced` | False only on a leader that takes writes now: application writes, changes of definitions, users and slots, and slot watches. The leader has a quorum of voters and has applied what its log inherited. It can take changes of the members before that. |
| `voted_for` | SHOW only. Member ID of the durable choice in `term`, or an empty string. If that member has left the group, its identity. |
| `last_term`, `last_index` | SHOW only. Unsigned position of the durable log end, including private uncommitted entries. |
| `applied_index` | SHOW only. Unsigned index of the last applied entry. |
| `durable_index`, `applied_durable_index` | SHOW only. Unsigned ends of the synced local log and of the entries that the tables hold durably. Both are 0 while `role` is `fenced`, because the log can have failed. |
| `progress` | SHOW only. On the leader an array with a map for each other member in ascending member-ID order: `member_id`, `identity`, boolean `connected`, unsigned `matched_index` and `applied_index`, boolean `needs_snapshot`, `entry_version` and `known_features` as in [versions](#versions-of-the-members), and `copy` as in [progress of a copy](#progress-of-a-copy). `applied_index` is the last entry that the tables of the member had in its last answer. Empty elsewhere. |
| `joining` | SHOW on a leader only. Array of the servers that asked to join under the ID of another member and wait, in ascending member-ID order, each a map with `member_id`, `identity` and `endpoint`. A server that has not asked for 10 seconds is left out. |
| `pending_changes` | SHOW on a leader only. Array of the [changes of the members](#changes-on-their-way) that are not complete. |
| `entry_version`, `known_features`, `log_entry_version`, `log_features` | SHOW only. Unsigned [versions](#versions-of-the-members) of this member. |
| `copy` | SHOW only. Map with the [progress of the copy](#progress-of-a-copy) that this member takes of the leader's directory, or NULL if it takes none. |
| `peer_secret_digests` | SHOW with ADMIN on `*` only. Array of [digests](#digests-of-the-peer-secret) of the peer secret. |
| `failures_tolerated` | SHOW on a leader only. Unsigned number of voters that can fail now before writes stop. It counts voters that are connected and at most 1,024 entries behind, less the majority. During a joint change the lower number of both sets counts. |

### Changes on their way

`pending_changes` names a change of the members from the moment the leader has taken it until its last log entry is committed. It does not matter whether a statement, a server that joins or the leader itself began it. The array is empty if there is none. Before you stop a member, check that it is empty, or that every change in it is `waiting`.

| Field | Meaning |
|---|---|
| `kind` | `join`: a server becomes a learner. `add`: a learner gets a vote. `remove`: a voter or a learner leaves. `replace`: a vote moves to another member. |
| `state` | `proposed`: the first entry is in the log of the leader and not committed. `joint`: it is committed, and until the final entry is too, a write needs a majority of `voters` and one of `incoming_voters`. `waiting`: the member that takes the vote has its place and still catches up. The old voter keeps its vote until then, and other changes can run meanwhile. |
| `member_id`, `identity` | The member that the change is about. For `replace` the one that loses its vote. |
| `successor_id`, `successor_identity` | For `replace` only: the member that gets the vote. |
| `from_configuration` | Unsigned `configuration_index` before the first entry of the change, or NULL if the log of the leader does not reach back that far. Compare it with the `n` of `AT CONFIGURATION` to recognize your own statement. |

- Changes come in the order of the log, those that wait last, and changes of one entry in ascending member-ID order. One entry can give several votes.
- `REPLACE MEMBER 'c'` appears twice, first as `proposed` and `waiting` and later with the vote as `proposed` and `joint`. Each time `from_configuration` is the one before that part.
- A learner that wants a vote is in `learners` with `wants_vote` true and not here until the leader has decided to give it one.
- A new leader finds the changes in its log, also one that the leader before it began. After its election a change can be here that is committed already, until the new leader has committed an entry of its own.
- An unfinished change is given up only by a new leader that does not have its entry. A former leader that is cut off names the change until it hears of the new one, so read SHOW on the leader with `writes_fenced` false.
- Other members do not have this field, because they cannot tell whether a change goes on. A joint change that is committed is in their `incoming_voters`.

### Versions of the members

| Field | Meaning |
|---|---|
| `entry_version` | The newest kind of log entry that the program of the member can store, as a number that rises. It is 1 now. |
| `known_features` | The incompatible [feature bits](../storage-format/feature-flags.md) that the program can open. |
| `log_entry_version` | The highest `entry_version` that an entry in the log of this member needs. It also counts entries that are not committed, and those that the log has dropped since the start of the member. |
| `log_features` | The feature bits of the directory of this member, with those that an entry of its log enables. |

The first two are the numbers of the [peer greeting](#peer-sessions). Each member reports its own, and the leader reports those of the others in `progress`, as the member last said them. They are NULL if the member has said nothing to this leader, which is not the same as 0. A new leader forgets those of a member that is not connected, because that member can return with another program. While `connected` is false, the numbers are those of the last connection.

An old program can read the log and the directory of a member if its `entry_version` is not below `log_entry_version` and its `known_features` has every bit of `log_features`. Note both numbers of the old program before an upgrade and compare them on every member before you go back.

Enable no feature from this comparison until the first voter with the old program is connected. The leader goes by what a voter said last in its term, so while that voter is stopped it still counts with the new program, and `ENABLE FEATURE` is accepted. The old program then refuses the entry. Once `progress` shows the voter as connected with the numbers of the old program, read `log_features` and `log_entry_version` again before you go on with the next member. If the old program does not know them, start the new program again on that member. From then on the leader writes nothing that this voter does not know, also in a later term.

### Progress of a copy

A member with the role `joining`, and one that has fallen behind the log of the leader, copies the directory of the leader. `copy` says how far it is.

| Field | Meaning |
|---|---|
| `state` | `waiting`: the member needs a copy and no try is running, because it has just begun to look for one or pauses after a failed try. `preparing`: the leader makes the private copy that it will serve. `copying`: the tables arrive. `installing`: all of them are here, and the member waits for its statements to end and switches. |
| `bytes`, `total_bytes` | Unsigned table bytes that are here, and all of them. |
| `files`, `total_files` | The same in files. |
| `failed_tries` | Unsigned number of tries that failed since the member began to need this copy. The log of the member has the cause. |
| `idle_ms` | Unsigned milliseconds since the copy last got further, measured with a clock that no change of the time of day moves. It gets further when a try has more bytes or files than every try before it, and when the leader has finished its private copy. Before that it is the time since the member began to need the copy. |

- `total_bytes` and `total_files` are NULL until the leader has said them. While the state is `waiting` or `preparing`, the numbers are those of the last try.
- Each try counts from 0 again. Bytes that an earlier try left count as soon as they are checked, so `bytes` then rises fast, but `idle_ms` goes on until the try has more than the ones before it. If the leader has made another private copy meanwhile, the tries count for that copy alone. A file that proves wrong at its end counts no more.
- `failed_tries` and `idle_ms` go on when another member leads, as long as the member still needs a copy.
- A copy that hangs or that fails again and again at the same place has an `idle_ms` that grows. In the second case `failed_tries` rises too. In the state `installing` it grows while a statement holds up the switch. While the leader prepares a large directory, or the member checks one large file, nothing moves for a while either.
- The leader has the same map in `progress`, from the last answer of the member to a heartbeat, and counts `idle_ms` on from there. If `connected` is false, it is what the member said last. It is NULL if the member takes no copy or has not said anything to this leader yet. An older program of the member does not report it, and then `needs_snapshot` is all that the leader knows.

### Digests of the peer secret

`peer_secret_digests` has one bulk string of 32 hexadecimal digits for each line of the [peer secret](../reference/server/replication-group.md#change-the-peer-secret) that this member accepts now, in the order of its file. The first one is the line that the member sends. Members that have the same line show the same digest, so you can see how far a new secret has come. The array is empty if the member cannot read its file, and then nobody can log in to it as a member.

- The digest is the first half of an HMAC-SHA-256 with the server secret of the [users file](../storage-format/users.md) as the key. The message is the ASCII label `chunkdb peer secret digest v1` and the SCRAM StoredKey of the line. The server secret is random, the same on every member, and in no reply, so a digest alone cannot be used to test guesses of the peer secret.
- A backup has the users file and so the key. With both, somebody could test guesses of a weak secret. So the field needs ADMIN on `*`, which can change the members anyway, and a user with only MONITOR gets the reply without it.
- A member with the role `joining` does not have the field, because the users of the group come with its first copy.

## A server without a group

A server that looks for its group has the state `waiting`. It has the state `joining` from the moment it asks a group for a place until it starts as a member. It advertises `quorum_failover`, and the map `replication.group` of its final HELLO has the fields of SHOW without `detail`, so a client or a readiness check can tell it from a standalone server there. `replication.role` is `unknown` and `read_only` is true. Every statement except `PING` and `SHOW REPLICATION GROUP` receives `INVALID_ARGUMENT reason=replication_fenced`. The connection ends when the server starts to serve.

A member with the role `joining` answers its users in the same way until its first copy is complete, and its `replication.role` is `unknown`. Its logins end then, unless the group has a user with the same verifier.

### Logins before the first copy

A server with the state `waiting` or `joining`, or with the role `joining`, does not know the users of the group. It takes only the users that its directory has, or the first administrator of its flags. Every other failed login of a user receives this reply, whether the server has the name or not:

```text
-ERR AUTH_FAILED reason=no_group_users this server has no users of the group yet; use another member
```

- The code is that of every failed login, so a client that does not know the reason treats it as one. The password can be right, so go on with the next member and do not ask for another password.
- A name that the server does not have can fail as often as it likes, and no source address is banned. After `--auth-ban-failures` failures from one address under names that the server has, all of them together, it takes no login under any of these names from that address for `--auth-ban-ms`, also not with the right password. The reply stays the same, because another one would tell which names exist. The audit log has the reason `banned`.
- The limit of failures for one connection holds for all names. A login that began before the first copy was complete ends in the same way. These failures count for nothing once the server has the users of the group.

The login of a member is no login of a user and keeps its own replies and its ban.

### Reasons to wait

`reason` in SHOW is one of the words below. `detail` is a text for people and can change. Only SHOW has it, because it can name the other servers.

| `reason` | Meaning |
|---|---|
| `starting` | The first answers are on their way. |
| `no_group` | The server creates no group, and no listed server that answers is in one. |
| `peer_unreachable` | A listed server does not answer. It could have a group, so nobody creates one. While the server joins, no member of the group answers. |
| `peer_list_differs` | A listed server has another peer list. |
| `peer_endpoint` | A listed server has another endpoint than the list says. |
| `equal_names` | Two servers have the same member ID. |
| `several_with_tables` | More than one directory has tables. |
| `group_known` | This server or a listed one has seen a group since its start, and no listed server is in it now. |
| `other_creator` | Another server creates the group. |
| `creating` | This server creates the group. |
| `group_found` | A listed server is in a group. |
| `admission_pending` | The leader adds this server to the group. |
| `no_leader` | The group has no leader that answers. |
| `name_in_use` | The group has another member with this member ID that has a vote or is in contact. |
| `join_refused` | The group does not take this server. `detail` has the error of the leader. |
| `group_mismatch` | A listed server is in another group than the one that `--replication-group` names. |
| `several_groups` | The listed servers are in different groups. |

## Membership writes

These statements require ADMIN on `*` and run on the leader. A simple `OK` confirms a committed change.

```sql
ALTER REPLICATION GROUP ADD MEMBER 'id' [AT CONFIGURATION n]
ALTER REPLICATION GROUP REMOVE MEMBER 'id' [AT CONFIGURATION n]
ALTER REPLICATION GROUP REPLACE MEMBER 'id' [WITH 'successor'] [AT CONFIGURATION n]
```

- `ADD` gives a learner a vote. If the learner replaces a voter, that voter leaves in the same change.
- `REMOVE` takes out a voter or a learner. While a learner replaces the voter of that member ID, it takes out the learner and keeps the voter.
- `REPLACE` with `WITH` moves the vote of the voter `id` to the learner `successor` in one change. Without `WITH` it admits the one server in `joining` that has this member ID, as a learner with `replaces`. That learner takes the vote once it has caught up. Then `voters` has its identity, and `configuration_index` rises again.
- `AT CONFIGURATION` makes the change only if `n` is the present `configuration_index`.

The leader also gives votes without a statement to learners that joined as `VOTER`, which raises `configuration_index` too. Operating instructions: [change voters](../reference/server/replication-group.md#change-voters), [replace a lost member](../reference/server/replication-group.md#replace-a-lost-member).

| Error | Action |
|---|---|
| `INVALID_ARGUMENT reason=not_leader` | Connect to the serving leader. |
| `INVALID_ARGUMENT reason=stale_term` | The session belongs to an earlier term. Rediscover the leader and log in again. |
| `INVALID_ARGUMENT reason=no_quorum` | Wait for a leader with a committed term start and current quorum contact. |
| `INVALID_ARGUMENT reason=replication_fenced` | The server is in no group, or this member failed and needs a restart. |
| `INVALID_ARGUMENT reason=membership_pending` | Let the current change settle before starting another. A leader also answers this while it hands over. |
| `INVALID_ARGUMENT reason=unknown_member` | The group has no member with this ID. A removed member is no member any more, and its identity cannot return. |
| `INVALID_ARGUMENT reason=configuration_changed` | The committed members are not those of `AT CONFIGURATION`. Read SHOW and decide again. |
| `INVALID_ARGUMENT reason=invalid_membership` | The member to add or the successor already has a vote, or the member to replace has none. Keep at least one voter. |
| `INVALID_ARGUMENT reason=would_lose_quorum` | The voters that are connected and at most 1,024 entries behind are no majority of the new voters or of the present ones. Bring a voter back first. |
| `INVALID_ARGUMENT reason=leader_removal` | The change would take out the leader that got the statement. [Transfer the leadership](#leadership-transfer) and send the change to the new leader. |
| `INVALID_ARGUMENT reason=member_alive` | `REPLACE` without `WITH` only: the leader heard of the old member within the last 2 seconds. Stop that server and repeat the statement. |
| `INVALID_ARGUMENT reason=no_replacement` | No server with this member ID has asked to join within the last 10 seconds. Start it. A new leader knows of it after its next request. |
| `INVALID_ARGUMENT reason=ambiguous_replacement` | Several servers in `joining` have this member ID, or another learner already replaces the voter. Stop or remove the wrong one. |
| `INVALID_ARGUMENT reason=endpoint_in_use`, `group_full` | The server to admit has the endpoint of another member, or the group has 64 members. |
| `INVALID_ARGUMENT reason=learner_behind` | Wait for the learner to confirm the leader's committed cut. |
| `INVALID_ARGUMENT reason=member_feature` | The program of the new voter or replacement lacks a feature of the group. Upgrade it. |
| `INVALID_ARGUMENT reason=log_exhausted` | The remaining index space cannot hold a joint and final entry. |
| `OUTCOME_UNKNOWN stage=replication_membership` | A proposal may survive a timeout or leadership change. Inspect the committed members on the next serving leader before making another change. |

## Leadership transfer

The leader takes this statement from a session with ADMIN on `*`.

```sql
ALTER REPLICATION GROUP TRANSFER LEADERSHIP [TO 'id']
```

With `TO` the named voter leads next. Without it the leader chooses the voter that has the most of the log. The reply is a map with the bulk strings `leader_id` and `leader_endpoint` and the unsigned `term` of the new leader. The old leader sends it once the start of that term is committed in its own log. `TO` with the ID of the present leader changes nothing and gets the same map, so the statement can be repeated after a lost reply.

New writes wait while the leader hands over. The leader gives up a member that it cannot ask within 2 seconds. After the question it waits for the answer or the end of the connection, which takes 2 seconds more at most. The waiting writes run there if the handover fails, and get `not_leader` with the new leader if it succeeds. Sessions of the old leader get `stale_term` or `not_leader` from then on.

| Error | Meaning |
|---|---|
| `INVALID_ARGUMENT reason=transfer_failed` | This member leads. The other member is away or more than 1,024 entries behind, stops itself, or did not get ready in time, or a change of a table took longer than 5 seconds. The term is the same then. If the other member lost the election, this one was elected again in a later term. Sessions from before must log in again in that case. The text says which. |
| `INVALID_ARGUMENT reason=not_leader` | This member does not lead, or another voter than the named one was elected. Send the statement to the leader in the reply if it is still needed. |
| `INVALID_ARGUMENT reason=unknown_member`, `invalid_membership` | No member has this ID, or it has no vote. |
| `INVALID_ARGUMENT reason=membership_pending` | A change of the members is not complete. |
| `INVALID_ARGUMENT reason=stale_term`, `no_quorum`, `replication_fenced` | As for a [write](#synchronous-writes). |
| `OUTCOME_UNKNOWN stage=replication_transfer` | A member was asked to lead, and no new leader is known 5 seconds after the statement began, or 2 seconds after the question if that is later. Look at `SHOW REPLICATION GROUP` on the members. No write is lost in this case. |

## Synchronous writes

A leader confirms a write after a majority of the voters has it. A member advertises the HELLO feature `sync_replication`. Its `replication.role` is `primary` with `read_only` false on the serving leader, and `follower` with `read_only` true elsewhere. Every member serves reads, watches, `SHOW COMMIT` and `FLUSH WAL` from its applied cut. A statement can [require a position](read-positions.md) that this cut must have reached. Writes, `COMPACT TOMBSTONES`, `CREATE TABLE`, `ALTER TABLE`, `DROP TABLE`, `SWAP TABLES`, `CREATE INDEX`, `DROP INDEX`, `CREATE SLOT`, `DROP SLOT`, `WATCH` with `SLOT`, `MIGRATE` and `ENABLE FEATURE` need the leader and a session that logged in during its term.

These are the complete replies of a member that is not the leader, of a leader without a quorum, of a leader to a session from an earlier term, and of a write that waited longer than `--replication-quorum-timeout-ms`.

```text
-ERR INVALID_ARGUMENT reason=not_leader leader_id=a leader_endpoint=chunks://a.example:4242/ the write was not applied: this member is not the leader
-ERR INVALID_ARGUMENT reason=no_quorum the write was not applied: the group has no quorum for it now
-ERR INVALID_ARGUMENT reason=stale_term the write was not applied: the leadership changed since this session logged in
-ERR OUTCOME_UNKNOWN stage=replication_quorum reason=quorum_timeout write outcome unknown: no quorum confirmed it in time; read the data, or repeat a write that has an ID
```

Every `INVALID_ARGUMENT` below is final: the write is not applied and never will be, so it is safe to send again. The connection stays open after each of these replies, except when `not_leader` [ends an open slot watch](ending-a-watch.md). Read the code and the fields. The text is for people and can change.

| Reply | What a client does |
|---|---|
| `not_leader` | Connect to `leader_endpoint` if it belongs to the known group. If it is empty, ask the other members with a pause. |
| `stale_term` | Log in again on the leader. The session keeps the term of its login. |
| `no_quorum` | Repeat after a pause. If it lasts, ask the other members for a new leader. |
| `OUTCOME_UNKNOWN` | Repeat a write that has an ID, on the current leader. Without an ID, read the data there first. |

| Error | Meaning |
|---|---|
| `INVALID_ARGUMENT reason=not_leader` with `leader_id` and `leader_endpoint` | Not applied. Both fields are empty while the leader is unknown. |
| `INVALID_ARGUMENT reason=stale_term` | Not applied. Log in again. |
| `INVALID_ARGUMENT reason=no_quorum` | Not applied. The leader has no current quorum, also for a statement that would change nothing, still applies inherited entries, could not claim the chunks within the wait limit, still changes another table, or found an undecided write on a table of `COMPACT TOMBSTONES`, `ALTER TABLE`, `DROP TABLE`, `SWAP TABLES`, `MIGRATE`, a slot statement or an index statement, or on any table for `ENABLE FEATURE`. |
| `INVALID_ARGUMENT reason=index_build_in_progress` | Not applied. The leader builds an index of the table, or of any table for a feature that tables have too. Wait for `CREATE INDEX`, or end it with `DROP INDEX`. |
| `INVALID_ARGUMENT reason=index_build_failed` with `member` | Not applied. This member could not build the index, so no member has it. The server logs have the cause. |
| `INVALID_ARGUMENT reason=entry_too_large` | Not applied. The commit, the records of the users that one statement changes, or the definitions that a migration changes exceed 20 MiB. |
| `INVALID_ARGUMENT reason=replication_fenced` | Not applied. The statement is one of `APPLY`, `PROMOTE TABLE`, `RECOVER TABLE`, `RESTORE TABLE` and `CREATE TABLE ... WITH follower`, which only a standalone server takes, or this member failed and needs a restart. |
| `INVALID_ARGUMENT reason=member_feature` with `feature` | Not applied. The text of `ENABLE FEATURE` names the voters that have not said in this term that they know the feature, and the learners that do not know it. Start or upgrade them and repeat the statement. |
| `INVALID_ARGUMENT reason=feature_unavailable` with `feature` | Not applied. A group cannot use this feature. |
| `OUTCOME_UNKNOWN stage=replication_quorum reason=quorum_timeout` | The wait limit passed. The entry keeps its chunks and is committed or replaced later. |
| `OUTCOME_UNKNOWN stage=replication_quorum reason=leader_changed` | The next leader decides. |
| `OUTCOME_UNKNOWN stage=replication_quorum reason=storage` | The local log failed after the entry was staged, or this member could not make a change of a definition that the group has. This member stops. |

A write with an [ID](request-ids.md) can be repeated on the serving leader after any of these. The leader answers the retained result, or performs the write if its entry was replaced. A repeat on the same leader waits for the pending entry.

`CREATE USER`, `ALTER USER`, `DROP USER`, `GRANT` and `REVOKE` run on the leader and get the same errors. After an unknown outcome look at `SHOW USERS` on the current leader, or repeat the statement there. A repeated `GRANT`, `REVOKE`, `ALTER USER`, `CREATE USER IF NOT EXISTS` or `DROP USER IF EXISTS` is harmless.

`CREATE TABLE`, `ALTER TABLE`, `DROP TABLE`, `SWAP TABLES`, `COMPACT TOMBSTONES` and `ENABLE FEATURE` answer when the leader has applied them. The leader can also fail to make a change that the group has, for example with a full disk. The outcome is unknown then too, and the next leader has the change. You can repeat `CREATE TABLE IF NOT EXISTS`, `DROP TABLE IF EXISTS`, `COMPACT TOMBSTONES` and `ENABLE FEATURE`. Look at `DESCRIBE` on the current leader before you repeat an `ALTER TABLE` or a rename. A second `SWAP TABLES` exchanges the tables back, so compare the `epoch` of a table in `DESCRIBE` with the one before the swap.

`CREATE INDEX` answers when the log has the index. If the leadership ends during the builds, also by a transfer or a planned stop, the reply is `not_leader`. After an unknown outcome look at `DESCRIBE` on the current leader, or repeat the statement there with `IF NOT EXISTS`. For `DROP INDEX` use `IF EXISTS`.

`CREATE SLOT` and `DROP SLOT` answer when the leader has applied their entry. After an unknown outcome look at `SHOW SLOTS` on the current leader, or repeat the statement there with `IF NOT EXISTS` or `IF EXISTS`. A consumer that loses its leader [continues on the next one](../reference/feed/slot-delivery.md#in-a-replication-group).

`MIGRATE` answers when the leader has applied all steps. After an unknown outcome repeat the same statement on the current leader. It answers `skipped` if the group has the migration, and applies it otherwise.

## Peer sessions

The members of a group are no users. A member logs in over TLS with SCRAM channel binding, the name `chunkdb.peer` and the first line of its [peer secret](../reference/server/replication-group.md#change-the-peer-secret) as the password. A login without the binding receives `AUTH_REQUIRED reason=channel_binding`, and a wrong secret `AUTH_FAILED`. A server that cannot read its own secret answers `INTERNAL reason=peer_secret`. A server that is in no group and looks for none has no secret and answers `INVALID_ARGUMENT reason=replication_fenced` to HELLO, which does not count towards a ban of the source address. The session of a member has no rights and no limits, and it runs only the statements below and `PING`. Other CQL receives `INVALID_ARGUMENT reason=peer_connection`.

Before a server has a group, it asks others with a statement that needs only this login.

```sql
REPLICATION PROBE
```

The reply is a map. `state` is `waiting`, `creating` or `member`, and `member_id` and `endpoint` are those of the server that answers. A server without a group adds the booleans `create` and `tables`, which say whether it may create the group and whether its directory has tables, `known_group` and `peers`. `create` is false for a server that accepts only a named group. `known_group` is the ID of the last group that a listed server reported to it since its start, or empty. A server that asked a group for a place names it also after a restart. `peers` is SHA-256 in hex over the ASCII domain `chunkdb replication peer list v1` and, for each endpoint of its list and its own, sorted and without repeats, the length in decimal digits, a colon and the endpoint in its compared form. A server that says `creating` has decided to create the group and asks everyone once more before it does. A member adds `group_id`, `genesis`, `leader_id` and `leader_endpoint`, both empty while unknown, and the unsigned `features` of its directory. The session of a user receives `AUTH_FAILED reason=peer_required`.

A server with an empty directory asks a group for a place with one more statement that needs only this login.

```sql
REPLICATION JOIN 'group-id' <entry-version> <known-features> $1 VOTER|LEARNER
```

The group ID can be empty. The two numbers are the `entry_version` and `known_features` of the peer greeting below. The parameter is the [member record](../storage-format/replication-membership.md#member-record) of the server, with the admitted index 0 and no state. The server chooses its identity at random and stores it before it asks. `VOTER` says that the member wants a vote once it has caught up. The answer comes at once and is a map with the bulk string `state`. Repeat the statement with the same identity every second until it is `admitted`. Keep the connection for that, because every login is a line in the [audit log](../server/logs.md) of the other server. The leader never adds one identity twice.

| `state` | Meaning |
|---|---|
| `redirect` | Ask the leader. It is in `leader_id` and `leader_endpoint`. |
| `no_leader` | This member knows no leader that can commit an entry. |
| `pending` | The entry that adds the member is not committed yet, or another change of the members is on its way. |
| `waiting` | The member ID belongs to a member that has a vote, or that the leader heard of within the last 2 seconds. A learner that is away longer loses its place to the new identity. A voter loses it with `REPLACE MEMBER`, and then the answer is `pending`. |
| `admitted` | The server is a learner. The map has `group_id`, `genesis`, the unsigned `admitted_index`, and as binary bulk strings `manifest` and `catalog`. The first is the [directory manifest](../storage-format/data-directory-manifest.md) of the group without the bit `quorum_failover` and the membership, the second the `chunkdb.catalog` record. |

| Error | Meaning |
|---|---|
| `AUTH_FAILED reason=peer_required` | The session has no login with the peer secret. |
| `AUTH_FAILED reason=peer_mismatch` | The record cannot be read or claims to be a member. |
| `INVALID_ARGUMENT reason=group_mismatch` | The server belongs to another group. |
| `INVALID_ARGUMENT reason=peer_mismatch` | The group knows the identity with another member ID or endpoint. |
| `INVALID_ARGUMENT reason=endpoint_in_use` | Another member has the endpoint. |
| `INVALID_ARGUMENT reason=member_feature` | The program cannot store the entries of the group or open its directory. Upgrade it. |
| `INVALID_ARGUMENT reason=group_full` | The group has 64 members. |
| `INVALID_ARGUMENT reason=log_exhausted` | The log has no index left. |
| `INVALID_ARGUMENT reason=replication_fenced` | The server is in no group, or this member failed and needs a restart. |

No answer says that the group removed the identity. A server that still asks has nothing of the group, and if it was removed before it heard `admitted`, it gets a new entry with a higher `admitted_index`. A server that heard it stops asking. It learns of its removal from `REPLICATION HELLO`.

The users are not in the answer. They come with the first [copy of the directory](#fetch-a-snapshot).

The peer then opens a control session with the statement below. The first three arguments are quoted CQL text literals.

```sql
REPLICATION HELLO 'group-id' 'sending-identity' 'genesis-sha256' $1
```

Connect to the receiving member's registered endpoint, validate its TLS certificate, and verify the SCRAM server signature. Send the group ID, your own identity, the common genesis digest and your own [member record](../storage-format/replication-membership.md#member-record) as the parameter. The receiving server checks the group and the genesis, and refuses its own identity. The record must have the member ID and endpoint that the receiver's log has for the sender. On success the reply includes `state` set to `bootstrapped`, `writes_fenced`, `group_id`, `member_id`, `identity`, `genesis`, `configuration_index`, and the unsigned integers `entry_version` and `known_features`. The first one is 1 and numbers the kinds of log entries that the program can store. The second one has the incompatible [feature bits](../storage-format/feature-flags.md) that it can open. A leader writes a newer kind of entry, or enables a feature, only after every voter has reported in its term that it knows it. Verify the group, the genesis and the receiving identity against the intended destination before treating the connection as a peer.

A mismatch receives `AUTH_FAILED reason=peer_mismatch`, and the session of a user `AUTH_FAILED reason=peer_required`. A member that the group has removed receives `AUTH_FAILED reason=member_removed` here and for each later VOTE, APPEND or FETCH, also on a connection from before the removal. It must not campaign any more. Believe this answer only after the login has completed and the server signature was right. A repeated admission on the same connection receives `INVALID_ARGUMENT reason=duplicate_peer`. A member can reconnect while its earlier session is still open.

An accepted cancellation or timeout with `applied=false` leaves the member unreserved by that statement. Once admission enters its decision, cancellation cannot replace the admission reply.

The log of the receiver can lack the entry that admitted the sender, while that member already needs a vote or leads. The admitted index in the record tells the two cases apart. If the receiver has committed that index and does not list the sender, the group has removed it. If not, the receiver admits the sender and keeps its record in memory until its own log commits that index. It connects to the endpoint in the record, can then vote for the sender, and takes its entries. It never counts the sender in a quorum before the log names it. A receiver keeps up to 64 such records and answers a further one with `BUSY reason=peer_introductions`. A record with the admitted index 0 is a mismatch. So is one with index 1 from another server than the founder, as long as the receiver has committed nothing.

Election peers verify the identities in both directions. Their peer HELLO includes the fields `term`, `role`, `leader_id` and `leader_endpoint` and a random per-process `instance_id` of 32 lowercase hexadecimal digits. The members to connect to are those of the latest and of the committed configuration in the local log, and those that this member admitted before its log names them. So a log entry can add or end a connection at any time. A member that left and came back, or that has another endpoint, needs a new connection. An inbound RPC must carry the instance ID observed on the live outbound connection to that sender's registered TLS endpoint. Closing that connection invalidates the binding. Only the authenticated destination's reply can count for that member.

## Votes and appends

```sql
REPLICATION VOTE 'instance' <term> <last-term> <last-index> 'prefix'
REPLICATION APPEND 'instance' <term> <previous-term> <previous-index> 'prefix' <commit-index> [ENTRIES $1 | SNAPSHOT $1]
REPLICATION TRANSFER 'instance' <term> <last-term> <last-index> 'prefix'
```

Send these statements only on admitted election connections. The numbers are unsigned decimal integers. The prefix is the 64-digit lowercase hex digest through the named position, all zeros at genesis. A heartbeat omits ENTRIES and SNAPSHOT. The parameter of ENTRIES is one checked [batch](../storage-format/replication-log.md#segments) that follows the named position. The parameter of SNAPSHOT is one [election catalog record](../storage-format/replication-membership.md#election-catalog-records). The sender's current term can exceed the entry term during reconciliation.

A leader sends SNAPSHOT to a peer that misses entries below the first position of its log. The record states the members, users and catalog at that position, whatever the entry there was. A receiver that already holds the position treats the statement as a heartbeat. Any other one refuses it, because its tables follow the log, and needs the leader's directory. It asks for none if the position is at or below its committed index or above the advertised commit index, if the record has an older configuration index than its committed one, or if the record does not name it. Other members at the same configuration index mean that one of the two logs is not of this group. The receiver then answers with an `INTERNAL` error and logs the reason.

A receiver that needs the directory opens another peer session to the leader and [fetches a snapshot](#fetch-a-snapshot) at the named position or above.

A leader sends up to 1 MiB of entries at once or a single larger one. The receiver syncs what it takes before it reports a match. When its tables are far behind, it takes only the first entries of a batch, or none, and the match names the last one that it holds. Send the rest at the next heartbeat. A member with the role `joining` takes no entry, grants no vote and reports index 0. From the first statement whose commit index reaches its own admission it fetches the directory of the leader. The leader sends it heartbeats without entries meanwhile. A leader can send heartbeats on a second connection while a large append is on its way. They name a position that the peer already confirmed.

A leader sends TRANSFER to a voter that shall lead next. The position is the end of its log, and everything through it is committed. The leader sends nothing else until the answer. The receiver treats it as a heartbeat first. If its own log ends at the same position with the same prefix, it begins the next term and campaigns at once. It refuses if it has no vote, stops, installs a directory or scans a table for an entry. The reply is that of an append with the boolean `accepted` in place of `matched`, and with the new `term` if the receiver campaigns. The rules for votes do not change, so the statement can only cause an election, never decide it.

The replies to VOTE and APPEND are maps with unsigned `term` and `index`, a 32-byte binary bulk `prefix`, and a boolean `granted` for votes or `matched` for appends. The reply to an append also has unsigned `applied`, the index of the last entry that the tables of the receiver have. While the receiver needs a copy of the directory, the reply also has the [progress of the copy](#progress-of-a-copy): the bulk string `copy_state` and unsigned `copy_bytes`, `copy_files`, `copy_failed_tries` and `copy_idle_ms`, and `copy_total_bytes` and `copy_total_files` once they are known. Accept a state that you do not know. A grant echoes the candidate's position proof. A match confirms the exact durable prefix through the supplied entry or heartbeat position. A refusal reports the receiver's last index as a probe hint and a zero digest. For a position that the receiver does not hold, the refusal reports its committed index with the prefix digest there. The leader can continue from that index if its log has the same digest. Step down on a higher term. Never count a refusal, duplicate, outdated term or mismatched proof. A connection without peer admission receives `AUTH_FAILED reason=peer_required`.

## Index offers

```sql
REPLICATION PREPARE 'instance' <term> $1
```

A leader sends this statement on its second connection at each heartbeat while it [builds an index](../design/INDEXES.md#replication-groups). The parameter is a [change entry](../storage-format/replication-log.md#definition-entries) with one ALTER of indexes alone, which the log does not have. Its last index definition is the offered one. Its revision is the first one that the leader's table had not given when the leader began to capture writes. For a [sharded table](../reference/tables/range-statements.md) the entry has the ranges section with the new definition, whose last index is the offered one, and an ALTER for each part, each with a revision of its own. The answer then stands for all parts together. The same bytes ask again about the same build. Other bytes are a new offer, also for the same definition.

The receiver begins the build and answers at once with a map.

| Field | Contents |
|---|---|
| `state` | `building`, also while the receiver waits for its table or for the feature `secondary_indexes`, `ready`, or `failed` |
| `done`, `total` | Chunks that the scan has read, and an estimate of all. `total` is 0 before the scan. |
| `reason` | The cause of a failure, otherwise empty |

Do not wait for a member that refuses with `INVALID_ARGUMENT reason=stale_term`, because it does not follow the sender in that term, or with `reason=replication_fenced`, because it needs a restart. Another `INVALID_ARGUMENT`, `SYNTAX` or `UNKNOWN_COMMAND` means that it cannot build the index. Every other error says nothing about the build, so connect and ask again. The receiver drops the build if the statement does not come again within ten seconds, but not before it has applied the entries that its log has then.

## Fetch a snapshot

A member that needs the leader's directory requests a snapshot on an admitted connection. Pass the leader's current term and the index of the position that the leader named.

```sql
REPLICATION FETCH SNAPSHOT <term> <index> [OFFSET <bytes>]
```

The leader serves a private copy of its directory at one applied index. While it makes that copy, the reply has only `state` equal to `preparing`, `commit_term` and `commit_index`. Repeat the request at offset zero after a second, also on another connection. One copy serves every peer until ten minutes pass without a request or the term ends.

A snapshot holds the metadata of the copy and the digest of its table tree. Offset zero pins those bytes for this transfer. Each reply has bulk-string `state` equal to `snapshot`, unsigned `commit_term`, `commit_index`, `snapshot_size` and `offset`, and binary bulk strings `sha256` and `data`. `commit_index` is the index of the copy. The digest is the 32-byte SHA-256 of the entire snapshot. Request consecutive fragments of up to 32,768 bytes on the same connection. The source releases the pinned bytes after the final fragment. A new connection must start at offset zero. An offset outside the pinned snapshot, or a nonzero offset without one, returns `INVALID_ARGUMENT reason=replication_offset`. A server that is not the serving leader, or that has another term or a lower commit index, returns `INVALID_ARGUMENT reason=replication_fenced`. A connection without peer admission receives `AUTH_FAILED reason=peer_required`.

The receiver checks the common digest, lengths, offsets, group, genesis and snapshot position. The snapshot starts the log of the receiver at the index of the copy, with a record of the members, users and catalog there. The receiver installs it only while it still follows that leader in that term and its own committed index is lower. No further exchange with the leader is needed. [Managed directory log durability](../durability/replication-group.md)

## Fetch a table tree

A snapshot names its tables by a [tree digest](../storage-format/replication-membership.md#guarded-directory-installation). Request the tree in pieces on an admitted connection.

```sql
REPLICATION FETCH TREE 'tree-sha256' [FILE <record-offset>] [OFFSET <bytes>] [LIMIT <bytes>]
```

The digest is 64 lowercase hexadecimal digits. Without `FILE` the piece comes from the encoded records of the tree. With `FILE` it comes from the file whose record starts at that offset among the records, and it continues through the files that follow. `OFFSET` counts bytes in the records or in the first file and defaults to zero. The server returns at most 1 MiB and at most `LIMIT` bytes.

Every reply is a map with bulk-string `state` and unsigned `commit_term` and `commit_index`. State `tree` adds the unsigned `offset` and the binary bulk strings `sha256` and `data`. The digest covers this piece alone. State `no_tree` means that the source holds other tables now. Fetch its snapshot again to learn the new tree. A position outside the tree receives `INVALID_ARGUMENT`.

Pieces depend only on the digest and the position. After a lost connection, open another peer session and continue with the first missing byte. Check every piece against `sha256`, every complete file against its record, and the records against the tree digest. A receiver can skip a file that it already holds with the same length and digest. The leader serves only the tree of its latest directory copy.
