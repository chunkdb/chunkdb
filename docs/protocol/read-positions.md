# Read positions

A read on a member of a [replication group](replication-group.md#synchronous-writes) can be older than a write that the leader has already acknowledged. A position closes this gap. The client takes it from a reply and puts it before a later statement on any member. The HELLO feature `read_positions` stands for everything on this page.

## Learn a position

Add `positions=true` to HELLO. The value is a Boolean literal or a one-byte Boolean frame, and it appears in the reply's `options`. The server then puts an [attribute](reply-encoding.md) before the reply of each statement that it runs. Without the option no reply changes.

```text
|2
$8
position
$39
1:a0123456789abcdef0123456789abcde:3:17
$14
position_index
:17
:42
```

The last line is the usual reply. The position covers every effect that this statement made or has seen, and all earlier statements of the connection. So it also keeps later reads from going back behind an earlier read.

- Keep the text as it is. It begins with the version of its form and names the group. Later versions can add fields.
- Keep one position for each group, the one with the highest `position_index`. `group_id` in the HELLO reply names the group of a connection. Two numbers of different groups say nothing about each other.
- The reply `OUTCOME_UNKNOWN` can have a position too. It does not cover the write whose outcome is unknown.
- A reply has no attribute if the server did not run the statement, for example after `CANCELLED`, `RATE_LIMITED`, a refused `AFTER` or a refusal before the parameters were read. Replies to HELLO, WATCH and UNWATCH, pushes and BACKUP STREAM have none either.
- The number is an index in the log of the whole group. Every user who asks for positions can see from it how fast the group writes, also without MONITOR and without rights on the tables.

## Require a position

```text
AFTER POSITION '<position>' [WITHIN <ms>] <statement>
AFTER LATEST [WITHIN <ms>] <statement>
```

`AFTER` stands before the statement on the same line. The statement runs as soon as the member has everything that the prefix asks for. If that takes too long, the server refuses it and does not run it. Parameters and the reply are those of the statement alone.

- `POSITION` works on every member. The statement sees everything through that position.
- `LATEST` works on the leader. The statement sees every write that was acknowledged before the statement arrived. The leader first asks a quorum whether it still leads, which takes one round trip. To read the latest state from another member, take the position from the reply of `AFTER LATEST PING` on the leader and require it there.
- A position holds on every later leader, also after a [transfer of the leadership](replication-group.md#leadership-transfer) or a planned stop. A wait for a position goes on during both. During a transfer the old leader answers `LATEST` until a quorum follows the next one. Then it refuses with `not_leader` and names the next leader if it knows it.
- `WITHIN` is the longest wait, from 0 to 60000 milliseconds. The default is 5000. With 0 the server does not wait. The [statement timeout](deadlines.md) and `CANCEL` end the wait too.

A statement that waits holds no worker. Keep the connection open in both directions until the reply: if the client closes its side, the server ends the wait and the connection. It cannot see that while unread input of the client is in the way, and then the time limit ends the wait.

While a statement like `ALTER TABLE`, `SWAP TABLES`, `CREATE INDEX`, `CREATE SLOT`, `MIGRATE` or `COMPACT TOMBSTONES` changes whole tables, the member counts as standing before that change for all tables. A statement that requires a later position waits for the end of the change, also if it reads another table. A member that first has to scan a table for a new index can take long. Choose `WITHIN` with that in mind, or ask another member.

A statement with parameters is refused at once if the user has no right on its table by the state that this member has now.

Put `AFTER` before `BEGIN` to give a transaction the requirement. Inside a transaction the snapshot is fixed, so `AFTER` is refused there. With `BEGIN ID` the prefix is no part of the [request that a repeat compares](request-ids.md#repeat-a-transaction). HELLO, AUTH, SHOW CONNECTIONS, CANCEL and KILL CONNECTION take no prefix.

| Error | What a client does |
|---|---|
| `TIMEOUT reason=position_timeout` with `applied=false` and `applied_index` | This member is behind. Ask another one, or wait longer. |
| `BUSY reason=read_wait_budget` | Too many statements wait on this member, or their parameters are too large together. Ask another one, or try again. |
| `INVALID_ARGUMENT reason=not_leader` with `leader_id` and `leader_endpoint` | `AFTER LATEST` needs the leader. Both fields are empty while it is unknown. |
| `INVALID_ARGUMENT reason=no_quorum` | No quorum confirmed this leader in time. Ask the other members for a new leader. |
| `INVALID_ARGUMENT reason=replication_fenced` | This member failed, stops, has left the group, has [no copy of its directory yet](replication-group.md#a-server-without-a-group) or runs without synchronous writes. Use another one. |
| `INVALID_ARGUMENT reason=position_group` | The position belongs to another group than this server. |
| `INVALID_ARGUMENT reason=position_version` | The position has a form that this server does not know. Use a member that runs a newer version. |
| `INVALID_ARGUMENT reason=position_unknown` | The group never committed this position. |
| `INVALID_ARGUMENT reason=position_invalid` | The text is no position. |
| `INVALID_ARGUMENT reason=position_in_transaction` | Put `AFTER` before `BEGIN`. The transaction stays open. |

The connection stays open after each of these replies.

## Standalone servers

A standalone server has one copy of its tables, and each read sees every write acknowledged before it. It accepts `positions=true` and sends no attribute. `AFTER LATEST` runs the statement at once, and `AFTER POSITION` gets `position_group`. A server with `--read-only` refuses `AFTER LATEST`, because it cannot know what the writer has done. On a [follower table](../REPLICATION.md) a read sees what the relay has applied.

[How it works](../design/READ_POSITIONS.md)
