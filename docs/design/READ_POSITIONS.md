# Read positions

A client can require that a read on any member of a replication group is not older than what it has seen. [Protocol](../protocol/read-positions.md)

## The position

A position is the group ID with the term and index of one committed log entry. The text form begins with a version. A server refuses another version with a reason of its own and never guesses.

The position of a reply is the last entry that began to change the tables of this member. It is read after the statement ended. An acknowledged write waited for its entry to be applied, so its entry is not after that. A read can see only entries that began before. The applied position alone would be too low. While a table changes, writes of other tables are applied and acknowledged behind it.

Nothing is stored for a session. Writes and reads of a session that did not ask do no extra work.

## The rule across leaders

Every table shows only committed entries, and two members never commit different entries at one index. So a member whose applied position is at least the index of a position has the entry that it names, whoever leads now.

A leader can lose entries that nobody committed, and the next one uses their indexes again. No reply ever carries the position of such an entry, because it was never applied. If a client sends one all the same, the index alone would match the new entry. A member therefore remembers where each term began in its applied log and refuses a position whose term differs with `position_unknown`. For an index from before its start or its last installation it only knows that terms never fall.

## The latest state

A leader that was replaced can believe for a while that it still leads. Its clock proves nothing. `AFTER LATEST` therefore begins a round. Every request to a peer remembers the number of the last round that began before it. A peer that accepts such a request in the leader's term had voted for no later leader when it got it. Once a quorum of the latest configuration has done so, no other leader can have committed anything before the round began.

The commit index that the leader reads then covers every write acknowledged before the statement arrived, also by earlier leaders, because the leader waits until an entry of its own term is committed. The statement runs when the tables have that index. An answer to a request from before the round does not count, even if it arrives later. One round serves all statements that wait when a request goes out, and a heartbeat goes out at once if no entries do.

The thread that brings an answer lets the waiting statements go on, because the applying thread can wait for a disk or for a change of a table. A worker looks once more before it refuses a statement with `no_quorum`.

A statement of the leader that found nothing to do waits for its round in the same way, only without the last step: [it has read the tables already](SYNCHRONOUS_WRITES.md#statements-and-replies). Its reply has the position of what it found.

A wait for the latest state belongs to one term. If the leadership ends, it is refused, even if the same member leads again.

A [handover](FAILOVER.md#handover) changes nothing in this rule. The successor campaigns without a timeout, but it needs a majority too, and a member that votes for it answers no more requests of the old term. So an answer to the old leader still proves that the next one had committed nothing before the round began, also after the old leader has asked. Only new writes wait during a handover. Reads go on, and heartbeats carry their rounds.

## Waiting

A waiting statement holds no worker and no lock. The worker starts the wait and gives the connection back to the I/O thread. There the statement counts as queued again, so CANCEL, KILL, the statement timeout and a shutdown end it as they end any queued statement. The applying thread wakes it, and `WITHIN` bounds it. A worker then checks the result and runs the statement.

A wait returns its line, input and output credit, so it takes nothing that other statements need. Its line, parameters and buffered input are charged to a pool of 128 MiB for all waits instead, with at least 16 KiB each. That allows 8,192 waits. One more gets `BUSY` and the connection goes on. After the reply the connection takes line credit again before it reads on.

The I/O thread looks at the socket of a waiting statement without taking input. If the client has closed it, the wait and the connection end.

The wait comes before the publication gate of the member. An installation of the leader's directory waits for all holders of that gate, and it can be just what the statement waits for. A wait for a position asks nothing of the election either, whose lock an installation holds while it switches files. So `WITHIN`, the statement timeout, CANCEL and KILL end the wait during an installation too. Only the plan of a statement with parameters and the statement itself need the gate. They wait for it [as without `AFTER`](CONNECTIONS.md#ownership), before `WITHIN` begins and after the position is there.

If the member can be behind the position, the table definitions here can be older than the statement expects. They then neither refuse it before the wait nor bound the frames that hold its values. The limits of tags, IDs and messages stay, and so do missing rights. Each frame is charged by the length that its header gives and waits for its credit in the same line as other statements. The statement is checked against the tables when it runs.

## A change of a table

The applied position stays before a change of a whole table until the change ends, although entries of other tables go on. A statement that needs a later position therefore waits for every table. The entries of tables outside the change are there, but the server knows which tables a statement reads only when it runs, and `BEGIN`, listings and changes of names read more than one. So the wait takes the safe side.

A change without a revision of a table, such as a rename, a migration, a new index or an entry with acknowledged slot positions, has a position like every other entry. A member normally builds an index [before the log has it](SYNCHRONOUS_WRITES.md#index-definitions), so its applied position moves on at once. A member without that build scans the table first, and until then a statement with a later position waits or times out.

A member that joined and has no copy of the directory yet refuses `AFTER` at once. It has no tables, and the copy can take far longer than a wait. The same holds for a server that still looks for its group. After the copy the position of the member is that of the copy.

A member that fails, stops or leaves the group ends every wait. The registry of waits has a mutex of its own, which no thread holds while it takes another one. So the I/O thread can drop a wait without meeting a disk sync. A waiting statement holds no lease of a table either, so a change that closes the table never waits for it. A leader that cannot begin a change of its own fails, and refuses the waits at once.
