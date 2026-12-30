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

A leader that was replaced can believe for a while that it still leads. Its clock proves nothing. `AFTER LATEST` therefore begins a round. Every request to a peer carries the number of the last round that began before it. A peer that accepts such a request in the leader's term had voted for no later leader when it got it. Once a quorum of the latest configuration has done so, no other leader can have committed anything before the round began.

The commit index that the leader reads then covers every write acknowledged before the statement arrived, also by earlier leaders, because the leader waits until an entry of its own term is committed. The statement runs when the tables have that index. An answer to a request from before the round does not count, even if it arrives later. One round serves all statements that wait when a request goes out, and a heartbeat goes out at once if no entries do.

A wait belongs to one term. If the leadership ends, it is refused, even if the same member leads again.

## Waiting

A waiting statement holds no worker and no lock. The worker starts the wait and gives the connection back to the I/O thread. There the statement counts as queued again, so CANCEL, KILL, the statement timeout and a shutdown end it as they end any queued statement. The applying thread wakes it, and `WITHIN` bounds it. A worker then checks the result and runs the statement. While it waits, it keeps input credit for its parameters only.

The wait comes before the publication gate of the member. An installation of the leader's directory waits for all holders of that gate, and it can be just what the statement waits for.

The frames of a statement behind `AFTER` are read without the table definitions of this member, because those can still be older. The statement is checked against the tables when it runs.

A member that fails, stops or leaves the group ends every wait. The registry of waits has a mutex of its own, which no thread holds while it takes another one. So the I/O thread can drop a wait without meeting a disk sync.
