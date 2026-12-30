# Synchronous writes in a replication group

A [replication group](../reference/server/replication-group.md) takes application writes on its [elected leader](FAILOVER.md#elections). Every member, the leader included, changes its tables only by applying committed log entries through one apply function. The leader plans a write, puts its complete effect in the log and waits. Nothing reaches a table, a feed or a client before the entry commits, so a failed quorum leaves nothing in the tables to roll back.

## The log

A log in one file would have to be rewritten for each append, which cannot carry a write load. So `chunkdb.replication.log` is a small checked header that is replaced atomically, and the member stores entries in append-only `chunkdb.replication.segments/segment-<16 hex digits>` files of about 16 MiB. The header holds the base position, the prefix digest at the base, an election record with the members at the base and the number of the first required segment. [Storage format](../storage-format/replication-log.md)

One write and one sync cover a batch of entries. A batch whose preceding index is below the current end replaces the suffix from there, so conflict repair is an append and needs no truncation journal. It may never replace entries at or below a commit index already read. An incomplete last batch is a torn append and is dropped. Any other damage stops startup. Startup writes the accepted part of the last segment to a new synced file, because after a failed sync the page cache can show bytes that never reach the disk. The commit index in a batch is only a hint and needs no sync of its own.

The whole retained log is also in memory. Entries that every table has durably leave it once their payload exceeds `--replication-log-retain-bytes`, down to half of that bound. While the leader serves a copy of its directory, it keeps the entries after that copy up to twice the bound.

## Entry payload

A write entry is `CKMW` with a list of sections. A flag marks a section as required: a member that does not know one refuses the append and stays behind instead of guessing. New kinds of change add sections or their own magic. The entry holds the transaction ID, creation time, user, optional request ID with its fingerprint, and for each table its epoch, name, revision and commit time, then for each changed chunk its coordinates, its preceding revision and one complete native WAL frame.

The frame is the one a standalone server writes. It is what the feed captures and what the replication push is encoded from, so a watch on any member sends the same push. The preceding revision makes the delta safe: a member applies a frame only onto exactly that revision. A chunk without content counts as revision 0 whatever deletion it remembers, and a frame onto it always carries the chunk columns. For these entries the prefix digest covers the SHA-256 of the payload. An entry is at most 20 MiB. A larger commit is refused before its decision with `reason=entry_too_large`.

## Claims

A write owns its chunks from planning until its entry is applied or cut. A chunk mutex cannot express that, because a waiting thread would block readers and could not hand the lock over after a timeout. The leader therefore keeps a claim table in memory with first-in, first-out queues. A written chunk is claimed alone until its entry is applied or cut. A chunk that a commit only read is shared, until the entry has its place in the log. A request enters all its queues in one step, so requests never wait in a circle. Reads take no claims and see the last applied state. Losing leadership discards all claims at once.

A waiting statement keeps its table lease. `WATCH` closes lease admission and waits for all leases, and the applier needs one too, so the applier may still take a lease while such a statement waits for others to end. Its wait then covers the applier as well.

## Lock order

A writer takes its request ID, table leases, claims and chunk mutexes, then the order mutex, the coordinator mutex and the election mutex. It releases everything but claims and leases before it waits. The applier takes table leases, the index staging lock and chunk mutexes, and never waits for a claim or the order mutex. It can wait for a checkpoint of a chunk at its backlog bound, so nothing that waits for a commit may run on the shared maintenance workers: expiry sweeps have one worker of their own here. A statement that waits for its turn and the cut of a directory copy exclude each other, because each would hold what the other needs from the applier. They take one gate in the order of arrival. A copy or a backup first waits outside this gate until no other one links files, which can take long. A statement leaves the queue on `CANCEL`, at its timeout or at the quorum timeout, before it has decided anything. A handover takes the same gate, so no change of a table and no cut runs beside it, and only one handover runs at a time.

The applying thread holds its own gate for each entry, and it can wait there for a change of a table that runs beside it. That change waits until no copy has the table pinned. A copy therefore never waits for the apply gate with its pins while such a change runs. A change that begins ends the wait. The copy then gives up its pins and catalog gates, waits for the end of the change and starts again. A member that fails to apply an entry fences itself before it leaves the gate, so no copy can hold a part of that entry.

The log file has one owner at a time, named by a busy flag under the election mutex. On a leader the log thread sets the flag, releases the mutex for the write and sync, and takes it again to record the result, so votes, heartbeats and new entries do not wait for the disk. An append from another leader waits for the flag. The log thread lets such a waiter go before its next batch, so constant writes cannot keep the applied position from moving. Recording the applied position and moving the base hold the election mutex through their syncs. That happens at most about once for each 4,096 entries or 16 MiB.

## A write on the leader

1. Check rights and the write fence: the session's term, leadership, quorum contact and an open sequence. Wait for room below 4,096 pending entries and 64 MiB, then for the claims. These waits honour `CANCEL`, the statement timeout and the quorum timeout, and their failure is definite: nothing was staged.
2. Lock the chunks and run the conditions, expressions, defaults, checks and transaction validation, and take the commit time. A single write is planned like a write with an ID. A write that changes nothing and has no message or ID answers the current revision here.
3. Take the order mutex, the next transaction ID for a commit with an ID or several tables, and the next revision of each table. Finish the frames, enter the statement decision and stage the entry. Holding the order mutex until the entry has its index makes log order and revision order agree in each table.
4. Release the chunks and wait for the entry's own result.

The sequence opens once the leader has applied its own term start, and with it every inherited entry. It starts above the table clock, the persisted clock ceiling and the name floor, and above the last transaction ID. A cut entry's revision may be used again, because no reader, feed or reply ever carried it.

## Group commit

The log thread takes every staged entry as one batch. Entries that arrive during the sync form the next batch. There is no timer. Peer workers send the same entries without waiting for the local sync, one request at a time for each peer, with up to 1 MiB of entries or a single larger one. A worker sleeps until there is an entry to send, a new commit index to announce or a heartbeat to send. Requests with entries have a deadline of ten heartbeats and one second for each MiB.

One peer connection carries one request at a time, so a 20 MiB entry on a slow link would look like silence. The leader keeps a second connection to each peer. Once an append has been on its way for a heartbeat, that connection sends heartbeats at the last position the peer confirmed. Their replies extend the leader's contact with the quorum and never count as a receipt.

The leader counts itself at its durable index, never at the end of its log. The commit index moves to the highest entry of the current term with a quorum of durable copies under the latest configuration. Application stops at the lesser of the commit index and the local durable index, so a table never contains an effect that the member's own log could lose.

## Applying

One thread on each member applies entries in index order. It locks the chunks of all tables, checks each preceding revision, applies the frames to private states, reserves the revision in the version clock, appends the unchanged frames to the native WALs without a sync, and then publishes all chunks, index changes and feed events. Every producer bound is held until the last table has published, so a transaction snapshot sees all of a commit or none of it. It then stores the retained result of a commit with an ID, completes the waiter and releases the claims. No transaction intent, group journal or shared durability log takes part, because the directory log holds the decision.

A compaction or a change of a definition can take long, so it runs beside this thread: in its statement on the leader and in a separate thread elsewhere. Entries of other tables go on. An entry of the same table, or another such change, waits for its end. Until then the applied position stays before the change, and a restart applies what follows again.

## Bounded backlog

A member holds at most 4,096 entries or 64 MiB that its tables do not have yet, or a single larger entry. When an append would exceed that, it takes the entries that fit, reports the index of the last one, and the leader tries again at the next heartbeat. If the quorum needs this member, commits slow down to its speed, the leader's own 4,096 pending entries fill up and writers wait or get `no_quorum`. If the quorum does not need it, the group goes on, and the member takes a copy of the directory once the log has moved past it. The leader admits a write below 64 MiB of pending entries, before it knows the size of the entry. Statements that plan at the same time can pass that by one entry each, so the bound is 64 MiB and 20 MiB for each worker.

Applied entries stay in the log until their tables are durable. When more than 128 MiB of them wait for the disk, the applying thread waits too, on a leader as on a follower. A member therefore keeps no more than the retention bound and these two limits, in memory and on disk.

An entry that is committed and cannot be applied is never skipped. The member fences itself, gives up leadership and stops the server. A preceding revision that does not match is divergence and has the same result.

## Durable applied position

`chunkdb.replication.applied` means that all tables and retained IDs are durable through its index. It advances in the background after 16 MiB or 4,096 applied entries, 30 seconds after the first of them, on `FLUSH WAL` and on a clean stop: note the applied index, run the WAL barrier of each changed table, write its position record, publish the retained results and the transaction counter, then replace the record. The log keeps every entry after it.

A change of a table, a collection and a compaction take a revision that no chunk holds. The position record of a table keeps the last one, so a member reports the same position after a restart. A copy of the directory has it too.

## Restart

1. Read the segments, drop a torn last batch and replace the last segment with a synced copy of what remains.
2. For each chunk named by an entry after the applied position, cut its native WAL at the first invalid frame. A power loss can leave a hole there, which ordinary recovery calls damage. A WAL whose header is all zero was never synced and is removed whole. Write the remaining bytes again, because after a failed sync another sync alone can succeed without storing them. Chunks no such entry names keep the ordinary rules. If the first entry that names a chunk turns out not to be committed, the cut bytes were durable data. The chunk must then still have the revision which that entry follows, or the member does not start.
3. Open the tables. A chunk at or above an entry's revision proves that this entry was committed, since only committed entries are applied. The [marker](#the-change-marker) proves the same for the last change of a whole table. The commit index is the highest of the last hint, the applied position and the last such entry.
4. Apply everything up to the commit index, with the changes of whole tables by the rules of the marker. Skip a chunk that already has the revision, but sync its WAL, which the stopped process may not have done. Otherwise it must have the preceding revision. Make the tables durable and write the applied position.
5. Join the group. Entries after the commit index stay in the log, unapplied and invisible, until the leader commits or replaces them.

Step 3 is what makes reads safe without contacting a peer: a crash in the middle of applying a transaction always ends with the whole transaction applied.

| Crash of the leader | Its log | Its tables | Result for the write |
|---|---|---|---|
| Before the local sync | May lack the entry | Unchanged | Kept if a quorum already synced it, otherwise committed or cut by the next leader |
| After the local sync, no quorum | Has the entry | Unchanged | Committed or cut by the next leader |
| After the quorum, before applying | Has the entry | Unchanged | Kept by every later leader, applied here after rejoining |
| While applying | Has the entry | Any part of it | Completed by steps 2 to 4 |
| After applying, before the reply | Has the entry | Complete, perhaps unsynced | Committed, the client does not know |

## Leadership change

A leader that sees a higher term or loses quorum contact completes every waiter as unknown, discards the claims and drops uncommitted entries it never wrote. A quorum of peers can commit an entry before the leader's own sync. The former leader keeps such an entry and writes it before it confirms anything to the new leader. Writes that were still planning get a definite refusal. It then applies what the new leader commits like any follower, including entries it staged itself. Its watches stay open: they carried committed events only, and events continue in the same order.

A planned change of the leader has none of these unknown outcomes. The leader takes the gate for changes of tables, lets no new request into the claims, and waits until every request with claims has staged its entry or given up and every entry is applied. Then it asks another member to lead. A request that waited for the claims goes on if this leader stays, and gets a definite refusal otherwise. [Handover](FAILOVER.md#handover)

A configuration change can overlap writes. A proposal needs no earlier configuration change in flight instead of an empty log. A learner counts as caught up once it has confirmed a position in this term within 1,024 entries of the commit index. [When the leader gives votes by itself](FAILOVER.md#membership-changes)

## Statements and replies

`SET BLOCK`, `DELETE BLOCK`, `SET CHUNK` and `COMMIT` of a write run on the leader with all their forms. `SET` and `DELETE` over an area or a block range and `SET CHUNKS` claim every chunk they select, evaluate all of them under the chunk locks and put the changed ones in one entry with one revision. A failed condition of one chunk refuses the statement. A conditional write is an ordinary entry, since the condition is decided under the claim. Expiry runs on the leader and commits each chunk like a write. Reads, transactions that only read, `WATCH`, `SHOW COMMIT`, `CHECK TABLE` and `FLUSH WAL` run on every member. [Replies](../protocol/replication-group.md#synchronous-writes)

[Table definitions](#table-definitions), [index definitions](#index-definitions), [slots](#slots), [users](#users-and-grants), [names](#renames-and-swaps), [features](#features) and [migrations](#migrations) change through the log as well. [Replicated definitions](REPLICATED_DEFINITIONS.md) has what their entries hold and how they are ordered against writes. `APPLY`, `PROMOTE TABLE`, `RECOVER TABLE`, `RESTORE TABLE` and `CREATE TABLE ... WITH follower` are for a [standalone server](FAILOVER.md#statements-for-a-standalone-server) and get `replication_fenced`.

A statement can find nothing to do: a repeated `GRANT`, an `IF EXISTS` or `IF NOT EXISTS` that applies, a value that is there already, or a condition that fails. It stages no entry, so no quorum has seen it. An old leader that does not know of the next one would answer from an old state. The leader therefore begins a round of contact after it has looked, and answers once a quorum has answered requests from after that. A member answers only while it has voted for no later leader, so the round needs no clock. Without it the statement gets `stale_term`, `not_leader` or `no_quorum`.

The right of a user is checked again when a statement stages its entry. It can have waited for a chunk, a table or its turn, and a `REVOKE` or `DROP USER` that was acknowledged meanwhile counts. A refusal there gives the claims back and stages nothing.

`NextChunkVersion` refuses a table of a member, so a local mutation path that was not converted fails before it writes anything.

## Reads

A read on the leader sees every write acknowledged before it. A leader cut off from its group can serve older reads until its election timeout makes it step down. A read on a follower sees a committed prefix. Such reads contact no peer. A statement behind `AFTER` can require a position on any member, or on the leader the latest state that a quorum confirms. [Read positions](READ_POSITIONS.md)

## Costs

A write waits for the slower of the local sync and the fastest quorum of round trips with their syncs, plus at most one batch already under way. A chunk takes one commit for each such round, and different chunks share rounds. Throughput needs concurrent writers, since a statement worker is occupied while it waits. The other members have four workers of their own, from their login on, so that waiting writers cannot make a healthy leader look dead. Planning runs in parallel and applying on one thread. A standalone server and an asynchronous follower check one null pointer at write admission and are otherwise unchanged.

## Collection and compaction

A standalone server replaces an empty chunk with a tombstone at its next checkpoint. A member of a group keeps an empty image instead, and the leader decides the collection for all. It notes the chunks that entries of its term emptied, and it reads the coordinate index of every table once when its term begins. After each durable applied position a background thread claims up to 256 of these chunks, checks that they are still empty and stages one maintenance entry with their deletions. Every member publishes the tombstones with one sync for each coordinate log and one inventory, and then removes the files. The log holds the deletions, so their WALs need no sync. A member that remembers another deletion of a chunk keeps its own. In a table with [slots](#slots) each member first writes the archive base of such a chunk, because the tombstone hides what the chunk was before its live WAL. The chunks of an entry share the syncs of their directories. The base, its descriptor and the WAL of each chunk still need their own, and later entries wait for them, so such a table gets at most 64 chunks in an entry.

`COMPACT TOMBSTONES` closes its table, and the applying thread needs the table for earlier entries. The statement therefore collects the empty chunks, closes the table on the leader and only then stages its entry. When the applying thread reaches the entry, it hands the turn to the waiting statement, which already owns the table, and goes on with other tables. A statement that finds an undecided entry of a write that stopped waiting gets `no_quorum`. The other members compact beside their applying thread. A compaction rewrites the coordinate logs and opens the table again. Unlike a standalone server it checkpoints no chunk for that, because the first frame onto a deleted chunk has all its columns. Only WALs from before the group in a table with chunk columns are checked for it. All of them use one bound and one revision. A compaction that would not raise the deletion floor stages nothing. The earlier writes of the table are durable before the [marker](#the-change-marker) of the compaction on every member.

## Table definitions

`CREATE TABLE`, `ALTER TABLE` and `DROP TABLE` are log entries too. An entry holds the decided effect and no file: the epoch, name and complete manifest of a new table, the resulting manifest of an altered one, or a version floor for the name of a dropped one. Every member makes the change itself, so it does not matter that members checkpoint into different files.

1. The leader closes the table, checks the statement against its data and makes its earlier writes durable. A narrower type, `DROP NULL` and `ADD CHECK` read every stored value here, and the table stays closed for that scan. A refusal up to this point is definite. An undecided write on the table gets the statement `no_quorum`.
2. It stages the entry and waits until the entry commits or the leadership ends. The quorum timeout does not apply here, because an entry that commits later would find the table closed. No write can come between, because writers wait for the table too.
3. When the applying thread reaches the entry, the statement takes its turn as for a compaction, publishes the change and opens the table again. The other members do the same beside their applying thread and trust the leader's checks, since their data is equal at this entry.

An `ALTER` has its own revision for each schema version that it adds, so the feeds of all members carry the new columns at the same position. Catalog watches run on every member and keep the catalog epoch of their server.

Entries find their tables by epoch. The name in an entry is the one that the table had when the entry was staged.

`DROP TABLE` raises the version floor in `chunkdb.manifest`. The vote is in the same file, so the election writes both under its lock.

## Index definitions

`CREATE INDEX` first makes the members [build the index](INDEXES.md#replication-groups). Nothing is decided and no other change waits during that time. Then the publication is one entry like a change of a table. `DROP INDEX` needs no preparation.

| Leadership ends | `CREATE INDEX` |
|---|---|
| During the builds, also by a handover, which does not wait for them | `not_leader`. All members drop their builds. |
| After the entry was staged | `OUTCOME_UNKNOWN reason=leader_changed`. The next leader keeps or replaces the entry, and the members keep their builds until they know. |
| After the commit, in the statement's turn | The statement finishes. |

The entry of an index change has the resulting manifest, and a member takes only the index definitions from it. A member uses a scan for this index that it has prepared, or scans first while reads go on, and closes the table only for the cut. A dropped index closes the table for a reopen. A scan keeps its table pinned, so every change that closes the table first stops a scan for an index there. The installation of a directory stops all scans, also that of an entry which the member applies, because the new directory has the effect of the entry. If the installation is given up, the member makes the change again. The end of a server stops such a scan too, also during its start, and the next start makes the change from the log. Only a build at a reopen runs to its end.

## Slots

Every member has the slots of a table, their positions and the archive that these need, so any of them can go on as the leader. Only the leader delivers a slot.

**Changes.** `CREATE SLOT`, `DROP SLOT` and the first owner of a slot are entries like a change of a table, and the table is closed for them on every member. The user who becomes the owner must still exist and have READ when the entry is staged. A new slot takes a revision of the table, which no write has, and starts there. An acknowledgement for an earlier slot of the same name is therefore always below it. Each member makes its own archive baseline at the entry: it checkpoints the chunks that have a WAL, so that the history of the slot begins with new files.

**Frontier.** A member applies an entry only when its own log and a quorum have it durably. The frontier of the slots is thus the applied revision, and a slot delivers a change without a sync of the table. A restart applies the entry again if the WAL lost it.

**Positions.** A consumer acknowledges in the memory of the leader. A thread of the leader collects the acknowledgements of all tables and stages them as one [entry](../storage-format/replication-log.md#slot-progress-entries), at most every 100 ms. So ten small entries a second carry any number of consumers, and a consumer that acknowledges every change costs the writers nothing more. A slot whose partitions moved together takes one position. The thread keeps a lease of each table in the entry until the entry is applied, as a writer does. No statement can close the table, or replace the slot by another one of its name, in between. Without a quorum it gives the leases up after the wait limit, and a statement on the table then gets `no_quorum`. It stages no second entry before the first one is decided.

An applied position is in memory. A member writes its slot files when it makes its tables durable, after their WALs, because a file must not name a position above the frames that the table still has. Until then the log keeps the entry. The thread that applies entries never waits for this file. Retention removes archived segments 32 at a time and lets checkpoints go on in between, so that thread waits for the removal of a few files at most.

**Retention.** Each member removes an archived segment once all positions in its own slot file are past it, since a restart goes on from this file. That is never less than the committed positions need. Only the leader compares the archive with `slot_max_bytes`, once a second, because the archives of two members differ. It puts the loss into the same kind of entry, after the acknowledgements that it has, and all members lose the slot there. A dropped column loses the slots that show it on every member by itself.

**Before other changes.** `ALTER TABLE`, a rename, a swap, an index, a feature, a compaction and a change of another slot make the applied positions durable together with the writes of their tables, before the [marker](#the-change-marker). A reopened table reads its slots from their file, and a restart passes over entries from before a finished change.

**A new leader.** A slot watch belongs to one term. When the term ends, the leader ends the watch with `not_leader` and drops acknowledgements that are in no entry. An entry in flight is kept or replaced by the next leader, as every entry. The next leader takes slot watches after it has applied everything that its log inherited, so it knows every committed position and has every committed change. The consumer continues after the last committed position. Claims, groups of members and takeovers are in the memory of the leader and start anew. Before a [handover](FAILOVER.md#handover) the leader stages the acknowledgements that it has as last entries, so a planned change repeats only what was acknowledged after them.

| Failure | What the consumer gets |
|---|---|
| Acknowledgement accepted, no entry yet | The changes again |
| Entry staged, not on a quorum | The changes again, or not, as the next leader decides |
| Entry committed, slot file not written | Nothing again. The log brings the position back |
| Member with the slot in a copied directory leads | Its history came with the [copy](#copying-the-directory) |
| Archive above `slot_max_bytes` | `SLOT_LOST`, on every member |

An entry for each acknowledgement was rejected, because it would double the entries of a busy group. Delivery by any member was rejected, because two members could not keep one consumer apart without another round trip for each change.

`--replication-create` accepts a directory that has slots. A server of its own can have acknowledged a revision that no chunk holds, such as that of a change of columns. Every member starts the revisions of a table above the frontier in its slot file, so no later leader gives such a revision to a write that the slot would miss.

## Users and grants

`CREATE USER`, `ALTER USER`, `DROP USER`, `GRANT` and `REVOKE` are entries of the same kind. A later version could compute another result from the statement, so the entry holds the result itself: the complete record of each changed user, or its removal, and the digests of `chunkdb.users` before and after.

1. The statement waits for its place behind other changes, checks the right of its user again, because an earlier change can have taken it away, and plans the new file from the present one. A refusal up to this point is definite. A statement that changes nothing, such as a repeated `GRANT`, stages no entry and [asks a quorum](#statements-and-replies) before it answers.
2. It stages the entry and waits as a table definition does. Logins and checks of rights go on meanwhile with the users from before.
3. In its turn it writes the marker, replaces the file and shows the new users to every open session. The other members do the same from their own file and the entry. The digest before must match the file, or the member stops, because its users are others.

The entry of a `DROP TABLE` also takes away the grants on exactly this name, so a later table of the name inherits none. Grants on a prefix and on `*` stay. The table goes first and the grants second, and a restart between them finds the table gone and finishes the grants.

A rename [moves the grants](#renames-and-swaps) on exactly the old name in the same way.

An election record repeats the digest of the users file. It is the digest that the log reached before the record, not that of the local file, because a new leader writes its record while changes of users can still wait for their application. Each member follows the digest through its log, also within one append that has a change of users and the next record. A change that does not start from the digest reached is refused before it is stored. After the redo of a start the file must have the digest of the applied position, or the member does not start. A file that was edited or restored by hand is found this way.

A right that was revoked on the leader still works on another member until that member applies the entry, and a new password can fail there for the same time.

The users of a copy and of a backup are those of its cut. A member that installs a copy cannot tell a user with a new password from another user of the same name, so it ends the open sessions of a user that has no verifier in common with the one before.

## Renames and swaps

`ALTER TABLE ... RENAME TO` is one entry with the epoch, the old name and the new name, a version floor and the records of the users whose grants move. `SWAP TABLES` is one entry with both tables and a version floor. Grants stay with the names there, so it changes no user.

1. The leader closes the tables, makes their writes and their last revision durable, checks the new name and stages the entry. A refusal up to this point is definite, also one for a directory that already has the new name. A swap closes neither table while it waits for a backup or a statement on the other one, so entries for both are applied meanwhile.
2. In its turn it writes the marker, records the version floor in the manifest of each table, moves the directories and syncs `tables/`. For a rename it then replaces the users file. It serves the tables under their new names, and the other members do the same.

The ceilings of two version clocks differ, so every member records the floor of the entry and not its own. All members then report the same chunk versions, and any of them can lead with a new table of the old name. Opening a table with a name floor puts its ceiling above that floor. The next move or `DROP TABLE` then takes a higher floor, so one name never shows the same version for two tables. A swap marks the slots of both tables for a resync on every member, and a rename keeps them.

A rename takes no revision of its own. Feeds keep their positions, and a watch of the table ends on every member. A consumer goes on in the same epoch under the new name.

Writes from before the change name the table as it was called then. They follow its epoch, so a member that is behind, a redo after a restart and the repair of a WAL after a power loss find the table under either name.

A restart looks for each epoch. Under the old name the redo makes the whole change. Under the new name it finishes the users. Two directories that cannot be exchanged in one step move under the [swap guard](SWAP_GUARD.md), which the start settles before it reads the log. No member can refuse a swap that the group has decided, so members use the guard on every platform where the file system has no exchange.

## Features

`ENABLE FEATURE` is an entry with the feature bits. A member that cannot store such an entry would stay out of the group until its upgrade, so the leader first asks what the programs of the others know. Each member names the bits of its program in the greeting of a connection and in its request to join.

1. The statement waits for its place behind other changes. If the directory and all tables have the feature, it [asks a quorum](#statements-and-replies) and answers.
2. Every voter must have said in this term that it knows the feature, or the statement gets `member_feature`. A voter that was connected in this term counts also while it is away. In the next term it has to say it again, because it can come back with another program. A learner stops the statement only if it has said that it does not know the feature. No write waits for a learner, and one that is away for good would hold up every feature.
3. For a feature that tables have too, the statement closes all tables together and makes them durable. While it waits for the last reader or writer, the applying thread still gets into every table, because a writer can wait for an entry of a table that is free already. A feature of the directory alone closes no table.
4. It checks the programs and the right of its user once more, stages the entry in the same step and waits as a table definition does.
5. In its turn it writes the marker, the manifests of the tables, and the directory manifest last. That file has the vote too, so the election writes it under its lock. The other members do the same.

An entry that needs the feature, such as a write with a tag or a new table, comes later in the log. Every member has finished the feature by then. A restart that finds the marker writes the bits that are missing and syncs the rest again.

The entry is the journal. The decision file of a standalone server, `chunkdb.feature.pending`, never exists in a member, and a member that finds one does not start. A start also refuses a directory manifest that lacks a feature of an applied entry.

A program that does not know a feature refuses the entry before it stores it. A server that asks to join has to know every feature of the directory and of the entries on their way. A learner whose program lacks one gets no vote.

A group always has `chunk_model`, `commit_groups`, `catalog_revision`, `feature_activation` and `quorum_failover`. It refuses `shared_durability_log`, `wal_archive` and `wal_archive_time`: members write native WAL, and no member archives.

## Migrations

`MIGRATE` is one entry with the effect of all its steps and the record for the [ledger](../storage-format/named-migrations.md): new and altered tables, slots, the records of changed users, the name, the statement and the time. Every member has the ledger. The entry is the journal, so `chunkdb.migration.pending` of a standalone server never exists in a member.

1. The statement waits for its place behind other changes. If the ledger has the name with the same text, it [asks a quorum](#statements-and-replies) and answers `skipped`. A name with another text is a mismatch.
2. A first step that checks stored values reads its table while that table takes no statement. All other tables go on meanwhile, also those that later steps change. An entry of a write that stopped waiting can still reach the table, and then the check runs once more at the end. The check ends when the leadership does.
3. The statement closes all tables of its steps together, as a [feature](#features) does. It applies the steps to private copies of the definitions. A step that fails refuses all of them. A table that ends as it was opens again here.
4. It makes the writes and slot positions of the changed tables durable, checks the rights for every step again, stages the entry in the same step and waits as a table definition does. An entry above 20 MiB is refused with `entry_too_large` before it is staged.
5. In its turn it writes the marker and then the parts in a fixed order: the directory of a new table, the manifests, the slot files, the users and the ledger last. Then it opens all tables and only after the last one admits statements. The other members do the same beside their applying thread.

The manifests come before the slots, because a table that opens between the two would lose a slot of a column that it does not know. A slot that is dropped and created again is one replacement. The new slot starts at a revision above every position of the old one, so a restart can tell them apart.

`DROP TABLE` is a migration of its own. Its entry has the dropped table, the grants that go with it and the record.

When every condition of the steps holds already, the entry has only the record, and no table stays closed for it.

A restart that finds the marker makes every part again that is missing, syncs the rest and keeps slot positions and writes that followed the migration. The entry names the number of records before its own. A member with another ledger stops before its first change.

After an unknown outcome repeat the statement on the current leader. It answers `skipped` if the migration was applied and applies it otherwise.

## Ranges

With the feature `range_parts` a group keeps [ranges of a cluster](../storage-format/ranges.md) in `chunkdb.ranges`, and one table directory, a part, for each table in each range. After every entry of the log the parts are exactly those that the records ask for.

A change that leaves the parts in place, such as the freeze of a range, is an entry `CKMR`. The leader keeps the records after the last entry of its log and makes the next ones from them under the order mutex, so no write enters the log between the decision and its entry. Like a write, it first waits for a handover that is under way and for room in the log. The applying thread replaces the file and syncs it. It writes no marker and closes no table. The file names its last entry, and that entry is committed. A restart applies only later ones.

A change that adds or removes parts is a definition entry with the new records in a section of its own. It runs like a `DROP TABLE`, for all of its parts together:

1. Plan the entry from the leader's records: the manifests of the new parts, the parts that go and the grants of a table that goes. If other records enter the log before the entry, it is refused with `range_busy`, and nothing has changed.
2. Close the parts that go, make each new part in a private directory and stage the entry.
3. In its turn write the marker, move the new parts into `tables/`, replace `chunkdb.ranges`, move the old parts away and publish the users.
4. Open the new parts, show the new records and end the watches and statements of the old parts.

A crash between two of these steps leaves the marker, and the restart makes what is missing. After the redo the start compares the parts with the records once more.

A statement on a whole sharded table first makes the new definition from the one in the range records, which every group has. It checks the size of the entry and the number of parts before a part closes. The entry has the new record and names each part here that follows it. The leader closes these parts together, checks the stored values of each and decides once. Behind one marker each member replaces the manifests and slot files of the parts, then `chunkdb.ranges`, then the users and the ledger. So a crash leaves all of them with the change or none, and the redo finishes what is missing. Without a part the entry changes only the record.

The leader makes the records of the entry under the order mutex from those after the last entry of its log. If a split or a move of the map came first, it refuses the statement with `range_busy`. A frozen range can serve again, and a copy has the definition of its source, so neither can miss a change. A range that ended never serves again.

Groups learn of a statement one after another. `AT DEFINITION` names the definition that it changes by a key over its number and content, so a group that took another statement refuses instead of drifting apart unseen. The record has the key before and the digest of the statement that made its definition, so the group knows a repeat. Nothing in a definition comes from the session, the flags or the clock of one server. Whether the cluster has a second group is asked once more under the order mutex, because one can join meanwhile. A target compares the IDs, numbers and definitions of all tables with those of the source before it begins a copy.

Only `NextRevision` gives a table a revision. It refuses a part while this group does not serve its range, so no write, expiry, collection, compaction or change of columns can follow a freeze in the log or run on a part that is still a copy. The leader reads such a part for empty chunks once its range serves again.

A statement finds a part only by its route. Before it takes a table it looks up its chunks, or the range that it names, in the published records, and it goes on with the part of that range alone. The type of every statement is listed there, so a new one does not compile before someone decides what it does with a sharded table. A read begins while its range is here. If the range is handed over during the read, the reply shows the state at the hand-over, because the old part never changes after that. A write is checked once more when it gets its revision. A transaction looks at its range before each statement, after its snapshot and at COMMIT. A group without a sharded table tests one number for each statement.

## The change marker

A compaction, a change of a definition, a rename, a swap, a migration, a change of a slot, of users, of features or of ranges with their parts is one entry with its complete effect, and changes run one after another. Before the first effect each member replaces `chunkdb.replication.apply` with the position and digest of the entry and syncs it. The tables of the change are closed by then, and their writes and slot positions are durable, except those of a table that the change drops. A failure before the marker leaves everything as it was.

The marker stays until the next change. It says that its entry is committed, that every change before it is finished, and that the earlier writes and slot positions of its tables are durable. A member that failed therefore begins no other change before its restart. A marker at or below the applied position says nothing more.

A leader can fail to make a change that the group has, for example because its disk is full. It can then open the table as it was, and a write planned on that would fit no member behind the change. So the leader stops leading before the table opens if the marker fails. In any case a write that has a table of the change waits until the end of the change is known, and a leader that failed refuses it.

A restart follows four rules:

1. The log must hold the entry of the marker with that term and digest, or the member does not start.
2. A change before the marker is finished, and the redo skips it together with the earlier writes and slot positions of its tables. It still keeps the results of request IDs. An `ALTER`, a new slot and a compaction give their revision to the table again, because no chunk holds it and a new leader must not give it twice.
3. The marked change can be done, half done or not begun. The redo applies it again and leaves finished steps alone.
4. A change after the marker never began. The redo applies it if it is committed.

| Crash of a member | State after the restart |
|---|---|
| Entry committed, before the marker | Without the change, until the member knows that the entry is committed |
| After the marker, before the first effect | With the change |
| Between two steps of the change | With the change |
| After the last step, before the applied position | With the change, and later writes are applied again |
| While the restart finishes the change | With the change |

The tables cannot tell all of this. Two changes of an option can leave the same manifest as none, so a table does not show whether an entry was applied.

## Copying the directory

A leader whose log no longer has what a peer misses offers the members at its base instead of entries. The peer then asks for a snapshot on a separate connection. The leader does not send its live files, which change with every write. It makes a private copy:

1. Wait until no backup links files on this member and no change of a table runs. Then pin every table and hold application between two entries. If a table changes or the set of tables is another one by then, release everything and start again. Otherwise take the backup cut of every table, its slots, the users, the features, the last transaction ID and the retained results of request IDs, all at one applied index. Statements go on planning meanwhile, and their entries wait.
2. Resume application. The backup keeps its cut by itself: it links images, WALs and [feed archives](../storage-format/feed-archives.md), leaves out later frames, and holds back checkpoints of a table until its files are linked.
3. Describe the copied tables as a tree of files with their digests, and serve it [in pieces](../protocol/replication-group.md#fetch-a-table-tree).

The slots come from memory, because their file can have older positions. Until the files are linked nothing leaves the archive of a table with a slot that is not lost. The copy then has every segment that a copied position still needs, and the base before each segment and each live WAL. The member that installs it has the same history of a slot as the leader.

Application never passes the commit index, so the cut is a prefix that every later leader keeps. The same procedure gives a safe cut on a follower and without a quorum. The files are staged beside those of a running backup, and neither removes the other's.

One copy serves every peer of the term. It goes away after ten minutes without a request, with the leadership and at the next start. The leader needs room for a second copy of its tables and of the history that their slots need.

The receiver stages the pieces, reuses equal local files and continues after an interruption. It then waits for its statements. Heartbeats and votes do not wait behind that, so a long read starts no election. If the member still follows the same leader, it starts no election until the end, stops its applying thread and switches tables, users, catalog, migration ledger, request results, log and applied position under one [guard](../storage-format/replication-membership.md#guarded-directory-installation). It sets the features of the copy in its own directory manifest right before the guard, because the guard names the bytes of that file. A stop in between leaves tables that lack a bit of the directory. The entry or the next copy brings it to them. A new term or a newer local commit in the meantime cancels the switch. The log starts again at the copy with a new segment. Tables that the member does not have at the same epoch are replaced, and the entries it held are no longer needed: the leader has all of them or has replaced them. While the new tables open, the member starts no election.
