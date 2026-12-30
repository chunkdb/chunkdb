# Replication and failover

The server replicates tables asynchronously, promotes a follower table by hand, and runs managed groups that elect a leader and change their membership. A managed group started with synchronous writes also takes application writes on its leader and confirms each one after a majority has it.

| Part | State |
| --- | --- |
| Table replication with [WATCH REPLICATION](REPLICATION_FEED.md) and [APPLY](REPLICATION_APPLY.md) | Works on standalone servers |
| `PROMOTE TABLE` | Works on standalone servers |
| [Managed groups](../reference/server/replication-group.md): creation, joining, bootstrap, directory log, directory transfer, elections, membership | Works |
| [Application writes with a quorum](#synchronous-writes) | Works in a group from `--replication-create`, and with `--replication-sync-writes on` in a bootstrapped one. Without either every member refuses them. |
| `CREATE TABLE`, `ALTER TABLE`, `DROP TABLE`, renames, swaps, `CREATE INDEX`, `DROP INDEX`, `MIGRATE`, users, grants and features in such a group | Works |
| [Slots](SYNCHRONOUS_WRITES.md#slots) in a group | Work. The leader delivers them. |

## Manual promotion

`PROMOTE TABLE t` requires ADMIN on `t`, the `table_lineage` feature, the exclusive writer lock and a connection outside a transaction. It promotes one follower under its existing name and grants. Fence the old primary outside chunkdb before promoting, including while it is unreachable. For a service using several tables, pause writes to the service, stop the incoming table and catalog streams, and verify a common application cut before promoting each table. Table promotion provides no atomic directory-wide cut.

Promotion waits for the table's statements, APPLY and backup pins. Once the table is exclusive, it makes its applied data durable and uses its completed revision as the fork. That cut can include a live progress push. The same progress alone can be lost by a follower restart before promotion, so compare the actual cut with the last known primary position when choosing a candidate. An isolated or lagging follower can be promoted after fencing, with any source commits beyond the cut lost from the new branch.

Promotion registers the private staging names, closes the store, and copies, rewrites, verifies and syncs the successor while holding the table's exclusive admission. Other names can change during preparation. Final publication checks the table name, epoch ownership and current directory version floor under catalog admission. The copy has a new epoch, the incoming epoch as its immediate parent, the chosen fork revision, and no follower option. The chunk data, producing revisions, commit times and retained deletion identities are preserved. The new clock starts above the fork and the effective name floor. The name floor exceeds the fork and is at least the directory version floor and the table's stored name floor. A client must refresh versions obtained in another epoch before using IF VERSION. The server cannot see versions issued only on a divergent branch.

Before publishing the directory guard, the server checks that the moves keep each source and its destination parent on the same device or volume. The guard records the moves and identities and binds the final manifest and a checked inventory of the successor. The writer changes the directory publication generation, parks the old follower and moves the successor under the table name. Read-only startup samples that generation across catalog admission. If the first move is refused and both original paths are still confirmed, the server durably withdraws the guard and keeps the follower. Recovery checks both table identities, the remaining paths and every successor file against the inventory before resuming the moves. Damage leaves the guard and follower in place.

The promoted name and epoch remain reserved while the successor opens. The server rechecks the directory version floor before serving it. An unconfirmed publication or a failure to open the durable successor fences the name and returns an unknown outcome. If private preparation fails after the store closes, the server reopens the follower with its live progress. Transactions using the closed store conflict, and a failed reopen fences the table. The server encodes `{table, epoch, parent_epoch, fork_revision}` before publishing the guard and returns it once the successor serves. A second promotion of a primary returns `INVALID_ARGUMENT reason=not_follower`. Check the table's role and epoch after an interrupted reply.

Old table watches end and transactions using the old table conflict when they next use that snapshot. A table-feed consumer can continue from the parent epoch at the exact fork while retained history proves continuity. Other positions require resync. Durable slots cannot be created on a follower, and promotion carries no slots or feed archives from the old stream. Recreate slots on the new primary and establish a new baseline when the consumer cannot prove continuity.

The local catalog retains its own epoch and advances with its existing revision rules. WATCH CATALOG reports the changed table descriptor, including its new epoch. Catalog positions belong to their source directory. An APPLY CATALOG consumer switching sources starts with the new source's whole catalog and must reseed table copies whose epochs changed.

## Discovery and rejoining in manual mode

The final HELLO map advertises `failover` and reports `replication` with the local `role` and `read_only` flag. A writer with only ordinary tables or no tables reports `primary`. A directory containing only followers reports `follower`, and one with both reports `mixed`. A failed catalog or an out-of-service table takes precedence and reports `unknown`. These are reports of local role, so two independent writers can both report `primary`.

SHOW STATUS reports the role and epoch of each table whose store it can inspect. Check the target table's serving state before routing writes, including fences that still allow reads. DESCRIBE supplies the table epoch, its fence if any, and `options.follower` for callers with table READ access. A local mutation on a follower returns `INVALID_ARGUMENT reason=follower` before disk admission. A push for an old epoch cannot route to the promoted table.

Keep a returning old primary fenced from writers and replication traffic, including after a process restart. Use it offline to inspect or recover writes absent from the promoted copy if needed. Rebuild the replica from a verified cut of the current primary, preserving that source's epoch and position in follower mode, and resume APPLY from that cut. The ordinary restore command creates an independent primary. The server has no follower restore, no automatic rebuild and no built-in process that copies the streams. A client program forwards them.

Go, JS and the CLI support ordered endpoint lists, authenticated HELLO and table-aware primary discovery. They can reject ambiguous observations from the servers they can reach. Manual promotion still requires operator fencing. Rediscovery after a follower refusal or lost connection preserves unknown write outcomes. Watch clients use the last delivered position when supported and honor resync when the new source cannot prove continuity.

## Managed groups

[Operating a group](../reference/server/replication-group.md) gives the steps, [the protocol](../protocol/replication-group.md) the statements, and [the storage format](../storage-format/replication-membership.md) the files.

### Creation

`--replication-create` makes a group of one from a stopped directory. The group ID and the member identity are random, so two directories never make the same group, also not from one backup. The directory then has the same files as a bootstrapped one, with elections and synchronous writes from the start.
With a peer list a server first asks every listed one, because a second group beside the first would split the data. It creates only if all of them answer without a group and agree on the list. The answers name one creator: a server with tables, then the lower member ID.
An answer can be older than a restart of its server with other flags. So the creator first tells everyone that it creates, and then asks all of them once more. Of two servers that both do this, at least one sees the other and steps back.
A server that waits remembers a group that a member reported to it, and tells it to the others. So the only member that comes back without its volume does not start over beside its own group. The memory ends with the process, except for a server that asked the group for a place. That one has the group ID in its request on disk.
A creator that stops before its decision is durable asks again at the next start. After the decision it is a member and asks nobody. Meanwhile the others get no answer from it and wait.

### Joining

A server with an empty directory asks the leader for a place with `REPLICATION JOIN`. It proves the peer secret first, and it checks the certificate of the leader and gets the proof of the secret back. The leader puts the server as a learner into the log, so a new leader knows it too. A learner counts in no majority, so a server that never arrives holds up no write. It keeps one of the 64 places of the group until another server takes its member ID.
The identity is random and belongs to one disk. The server stores it before it asks, so a repeated question finds the same entry. A new disk is a new identity: a member that forgot its vote could otherwise vote twice in one term.
A new identity takes the member ID of a learner that has been away for an election timeout. A member with a vote keeps its ID until an operator removes or replaces it. An empty volume that was mounted by mistake must not take a vote away.
The answer has the directory manifest and the catalog record, because the tables of all members have the same commit owner. The tables and the users come with a copy of the leader's directory. The entries since the genesis would not do, also if the leader still has all of them, because the founder can have had tables before the first one. So the member takes no entry before the copy.
The copy is a [guarded installation](../storage-format/replication-membership.md#guarded-directory-installation) like that of a member that fell behind. Until it is complete the member has the role `joining`, answers no reads and never campaigns.

### Bootstrap

All members of a bootstrapped group start from byte-identical copies of one stopped directory. The genesis digest covers that copy.
The first start stores the digest, the group ID, the local member ID and the roster in a synced decision before it publishes the membership. The directory then has the feature `quorum_failover` and never serves standalone writes again.
A roster entry binds a member ID to an endpoint. The roster is the list of members before the first election. From then on every election record in the log names all members with their identities and endpoints, and the newest one counts. With synchronous writes other servers can [join](#joining) later. Without them a learner that starts later must already be in the roster.
An interrupted bootstrap keeps the directory fenced and resumes from its decision.

### Directory log

`chunkdb.replication.log` is one checked file of at most 64 MiB and 65,536 entries. The writer replaces it atomically for every append, together with the commit index. A group with synchronous writes stores its entries in [append-only segments](SYNCHRONOUS_WRITES.md#log-version-4) instead.

- An append must match the previous term, index and prefix digest. A conflicting uncommitted tail is replaced. A committed entry never is.
- The commit index can rise only to the last position that the request matched or supplied.
- A committed entry is applied under a checked decision that names its term and index. Startup finishes an interrupted apply before it serves.
- The applied prefix is compacted into a base record at 64 entries or 32 MiB.

### Catch-up

The leader sends a member the entries that it misses. A member whose missing entries are no longer in the leader's log takes a copy of the leader's directory, which starts with a snapshot of its metadata.
The member stages the snapshot beside its tables and rechecks the term and its own position before it installs it. A guard finishes an interrupted installation at the next start. Reads see the old cut or the new one.
A snapshot names the tables by a digest. The files travel separately in pieces of at most 1 MiB, so the size of the tables has no fixed limit, and an interrupted transfer continues. A learner whose catalog is older than the group's joins in this way.

### Elections

- A leader sends a heartbeat every 200 ms. Each voter waits a random time between 5 and 10 heartbeats before it campaigns. The only voter of a group campaigns at once.
- A member syncs a new term, and its vote, before it answers. It votes once in a term.
- A vote goes only to a candidate whose durable log is at least as new, by the term of the last entry and then the index.
- A candidate needs a majority of its configuration. During a membership change it needs a majority of the old and of the new voters.
- A new leader commits a first entry of its own term before it accepts changes.
- A leader that loses contact with its majority for an election timeout stops accepting changes.
- A candidate asks for votes at once, and a new leader sends its first entry at once. Neither waits for the next heartbeat.

Terms and majorities protect the log. Clocks only decide when an election starts.

A peer session checks the login, the group, the genesis digest, the member's own record and the identity of the live process at the registered endpoint. Never run two processes with one identity, and never restore an older copy of a member that has voted.

### Membership changes

Every change of the voters first commits a joint configuration of old and new voters, then the final one. One change can move several votes. Each member uses the newest configuration in its own log, committed or not. Learners count in no majority, so one entry adds or removes them.
A learner must hold the leader's committed cut before it can become a voter. With synchronous writes it can be up to 1,024 entries behind, but it must have confirmed a position to this leader. The final configuration no longer lists a removed member, and its identity cannot return. A leader refuses a statement that takes itself out.
The leader refuses a change if the healthy voters, which are connected and at most 1,024 entries behind, are no majority of the old and of the new set. A connection alone is not enough, because a voter that is far behind confirms no write.

The wish for a vote and the voter to replace are in the log, so the next leader goes on with both. The leader looks at each tick for learners that want a vote:

- A learner has to follow for 2 seconds without a break. A server that comes and goes would only make writes wait.
- A vote is given only if as many voters can fail afterwards as before. An added voter that is healthy never lowers this number, but only an odd number of voters raises it.
- A learner that would make the number even waits up to 30 seconds for a second one. Two voters depend on both servers, and one voter only on itself, so servers that start together become three voters in one step. The wait has an end, because a group can be meant to have two members or grow by one at a time.
- While a voter is away, the even number is not made. The group would then need the learner too for every write, and gain nothing. An administrator removes or replaces the voter, or it returns and then follows for 2 seconds without a break itself.
- A replacement does not change the number, so it only has to catch up.

Nothing takes a vote away without a statement. A short failure therefore changes no configuration, and a wrongly mounted empty volume cannot take over a vote.

A replacement keeps the lost voter in the set until the new one has the data. A group of three needs two of its three voters all the time. To remove the lost one first would leave two voters that are both needed during the copy, and to add the new one first would need three of four.
If the lost member returns before the exchange, it is a voter again and still leaves when the replacement has caught up, unless an administrator ends the replacement. If it leads at that moment, it hands over first, because it would step down with writes on their way. The next leader makes the change. After 10 seconds without a successor, or if no other voter that stays follows closely, the change goes on, and the leader steps down when it commits. A leader that is elected in the middle of its own removal does the same before it writes the final configuration.

### Handover

A leader lets another voter lead on a [statement](../reference/server/replication-group.md#move-the-leadership), before a planned stop, and before it loses its vote.

1. It chooses a voter that is connected and at most 1,024 entries behind, in its log and in its tables. Members that have finished every change of a table come first, and then the one with the most of the log. Each member that it tries gets only a part of the time, so one with a long change does not use it up. A voter that is to be replaced itself comes last. A leader that loses its vote never chooses one, because the two would pass the leadership to each other.
2. It waits for its turn among the changes of tables. Then it waits until the tables of the successor have the last such change. Writes go on until here. A member that still changes a table could take no write as the leader.
3. New writes wait now. Those on their way end with their result. The acknowledged positions of slots go into the log.
4. When the successor has the end of the log, the leader asks it to campaign. The successor begins the next term at once and needs a majority of votes, as always. The old leader has no newer entry, so it gives its vote too.
5. The old leader steps down with the first message of the new term. It refuses the writes that waited and names the successor. It reports the new leader once the start of the new term is committed in its own log.

The question only begins an election, and terms and majorities decide it. So a term never has two leaders, whatever message is lost. The writes wait for 2 seconds at most until the question, and then until the answer. If the successor refuses, or its connection ends, they go on at once. The connection ends 2 seconds after a question without an answer. A statement has 5 seconds in all, and a planned stop has `--replication-handover-ms`.

A healthy handover takes no timer. From the pause of the writes to the first write on the new leader it needs one round for the writes on their way, one message, one sync of the vote on the successor and on another voter, and the commit of the first entry of the term. Without a handover the others notice the loss of a leader after 1 to 2 seconds.

A server that is told to stop starts no election any more and takes no leadership, but it still votes. So two members that stop at the same time do not hand over to each other.

| Failure | Result |
| --- | --- |
| The question gets lost | The old leader goes on. A question that arrives late finds other entries in the log and is refused. |
| The successor stops before it campaigns | The old leader goes on in its term. |
| The successor stops after it began its term | If the old leader heard of the term, the others elect a leader as after a crash. Otherwise it goes on, and the higher term causes one election when the successor returns. |
| The old leader stops after the question | The successor needs the vote of another voter and leads at once. |
| The network cuts the successor off | It gets no majority. The side with the majority keeps its leader or elects one. |
| Two statements at once | The second one waits for the first and is refused by the old leader, which names the new one. |
| No majority | The leader refuses the statement. |

### What a failure does

| Failure | Result |
| --- | --- |
| A leader is told to stop | It [hands over](#handover) first. |
| The leader stops before a majority stored a change | The next leader can keep or replace the change. The client's result is unknown. |
| The leader stops after a majority stored it | Every later leader has the change. |
| The network splits | The side with a majority can elect a leader. The other side accepts no change. |
| A member returns with an old term | It learns the new term, and follows. |
| A member loses its disk | It joins again with a new identity. A learner is replaced by itself, a voter after `REPLACE MEMBER`. |
| The leader stops during a change of the voters | The next leader finishes the change if its log has the joint entry. Otherwise the change never happened. |

## Synchronous writes

[Synchronous writes in a replication group](SYNCHRONOUS_WRITES.md) describes the write path, the log, restart and the copy of a directory. It keeps these rules:

- The leader replicates the prepared result of a commit, with its revisions, times and metadata, so every member publishes the same bytes.
- Success needs a durable copy on a majority of the voters. Neither a slot's ACK nor the reply to APPLY proves such a copy.
- Reads and watches see only the committed and applied prefix.
- Cancellation and a statement timeout can stop a write only before its entry can survive. After that point the reply is the real outcome or `OUTCOME_UNKNOWN`.
- `CREATE TABLE`, `ALTER TABLE` and `DROP TABLE` replicate their decided effect, with the epoch and schema version that the leader chose.
- A [rename or a swap](SYNCHRONOUS_WRITES.md#renames-and-swaps) moves tables by their epochs, and a rename moves the grants in the same entry.
- `ENABLE FEATURE` needs a program that knows the feature on every voter, not only on a majority. See [Features](SYNCHRONOUS_WRITES.md#features).
- The next leader has all steps of a [migration](SYNCHRONOUS_WRITES.md#migrations) or none. A repeat of the statement there answers `skipped` or applies it.
- Followers do not run expiry or collection on their own.
- The [positions of slots](SYNCHRONOUS_WRITES.md#slots) go through the log, and every member keeps the history that they need. The next leader continues each slot after its last committed position.
- Table epochs and feed positions do not change with a leader. A consumer continues on any member that has reached its position.

A client can act on [the exact replies](../protocol/replication-group.md#synchronous-writes) of a follower, of a leader without a quorum and of a write that timed out.

## Statements for a standalone server

`APPLY`, `PROMOTE TABLE`, `RECOVER TABLE` and `RESTORE TABLE` have no place in a group with synchronous writes and get `replication_fenced`, and so does `CREATE TABLE ... WITH follower`. A group has no follower tables, a member recovers a table by a restart or a copy of the directory, and the data of a restored table does not fit into the log. `BACKUP` changes nothing in the group, so [every member runs it](BACKUP_DESIGN.md#members-of-a-replication-group).
