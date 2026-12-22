# Replication group protocol

`SHOW REPLICATION GROUP` requires MONITOR or ADMIN on `*`. Its reply is a map. These are all the fields for each state.

| State | Fields |
|---|---|
| `standalone` | `state` only |
| `bootstrap_required` | `state`, `writes_fenced` and `elections_fenced` both true, and an empty `voters` array |
| `bootstrapped` | `state`, both fence booleans, `group_id`, `member_id`, `genesis`, `roster_digest`, `voters`, unsigned `term` when a term record is present, and unsigned `commit_term` and `commit_index` when fetch or election state is available |

`state` and the identity fields are bulk strings. `group_id` is 32 lowercase hexadecimal digits. `genesis` and `roster_digest` are 64 lowercase hexadecimal digits. Each entry in `voters` is a map with bulk strings `member_id`, `endpoint` and `peer_user`, in ascending member-ID order. The roster digest is SHA-256 over the immutable bootstrap count, identities and optional learner mask from the [membership record](../storage-format/replication-membership.md).

`term` is the persisted local term. It can be ahead of `commit_term`, which identifies the last committed log entry. Members with learners or election state also include `learners` and `incoming_voters` in the same format as `voters`. These three arrays reflect the committed configuration. During a joint change, `voters` is the old set and `incoming_voters` the proposed set. Otherwise `incoming_voters` is empty.

A managed server appends `quorum_failover` to its final HELLO `features` array and adds `replication.group` with the state, fences and available identity fields from SHOW. Without synchronous writes its outer `replication.role` is `unknown` and `replication.read_only` is true for table data. After election admission, SHOW and the nested HELLO group include `term`, `role`, `leader_id` and `leader_endpoint`. The server binds the session to this term.

| Election field | Meaning |
|---|---|
| `role` | Bulk string `follower`, `candidate`, `leader`, `learner`, `removed` or `fenced`. Voting eligibility uses the latest durable configuration, including a pending change. |
| `leader_id`, `leader_endpoint` | Advisory member ID and roster URI, empty while unknown. |
| `writes_fenced` | False only when the leader can admit managed membership writes. With `mode` `synchronous` it then takes application writes and table definitions too. User, index and slot changes remain fenced. |
| `elections_fenced` | True when the election service is disabled or a local failure requires recovery. Learners cannot campaign, and a candidate counts their votes only after its log admits them as voters. |
| `voted_for` | SHOW only. Member ID of the durable choice in `term`, or an empty string. |
| `last_term`, `last_index` | SHOW only. Unsigned position of the durable log end, including private uncommitted entries. |
| `applied_index` | SHOW only. Unsigned index of the last applied entry. |
| `mode` | `membership`, or `synchronous` when the leader also takes writes to tables. |
| `durable_index`, `applied_durable_index` | SHOW with `synchronous` only. Unsigned ends of the synced local log and of the entries that the tables hold durably. |
| `progress` | SHOW with `synchronous` only. On the leader an array with a map for each other member: `member_id`, unsigned `matched_index` and boolean `needs_snapshot`. Empty elsewhere. |

## Membership writes

`ALTER REPLICATION GROUP ADD MEMBER 'id'` and `ALTER REPLICATION GROUP REMOVE MEMBER 'id'` require ADMIN on `*`. A simple `OK` confirms a committed change. [Operating instructions](../reference/server/replication-group.md#elect-a-leader-and-change-voters)

| Error | Action |
|---|---|
| `INVALID_ARGUMENT reason=not_leader` | Connect to the serving leader. |
| `INVALID_ARGUMENT reason=stale_term` | The session belongs to an earlier term. Rediscover the leader and log in again. |
| `INVALID_ARGUMENT reason=no_quorum` | Wait for a leader with a committed term start and current quorum contact. |
| `INVALID_ARGUMENT reason=replication_fenced` | Check election admission. Only group membership changes are writable. |
| `INVALID_ARGUMENT reason=membership_pending` | Let the current change settle before starting another. |
| `INVALID_ARGUMENT reason=unknown_member` or `reason=invalid_membership` | Check the bootstrap identities, current voters and prior removals. Keep at least one voter. |
| `INVALID_ARGUMENT reason=learner_behind` | Wait for the learner to confirm the leader's committed cut. |
| `INVALID_ARGUMENT reason=log_exhausted` | The remaining index space cannot hold a joint and final entry. |
| `OUTCOME_UNKNOWN stage=replication_membership` | A proposal may survive a timeout or leadership change. Inspect the committed roster on the next serving leader before making another change. |

## Synchronous writes

A directory with synchronous writes advertises the HELLO feature `sync_replication`. Its `replication.role` is `primary` with `read_only` false on the serving leader, and `follower` with `read_only` true elsewhere. Every member serves reads, watches, `SHOW COMMIT` and `FLUSH WAL` from its applied cut. Writes, `COMPACT TOMBSTONES`, `CREATE TABLE`, `ALTER TABLE` and `DROP TABLE` need the leader and a session that logged in during its term.

These are the complete replies of a member that is not the leader, of a leader without a quorum, of a leader to a session from an earlier term, and of a write that waited longer than `--replication-quorum-timeout-ms`.

```text
-ERR INVALID_ARGUMENT reason=not_leader leader_id=a leader_endpoint=chunks://a.example:4242/ the write was not applied: this member is not the leader
-ERR INVALID_ARGUMENT reason=no_quorum the write was not applied: the group has no quorum for it now
-ERR INVALID_ARGUMENT reason=stale_term the write was not applied: the leadership changed since this session logged in
-ERR OUTCOME_UNKNOWN stage=replication_quorum reason=quorum_timeout write outcome unknown: no quorum confirmed it in time; read the data or repeat the write with its ID
```

Every `INVALID_ARGUMENT` below is final: the write is not applied and never will be, so it is safe to send again. The connection stays open after each of these replies. Read the code and the fields. The text is for people and can change.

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
| `INVALID_ARGUMENT reason=no_quorum` | Not applied. The leader has no current quorum, still applies inherited entries, could not claim the chunks within the wait limit, still changes another table, or found an undecided write on the table of `COMPACT TOMBSTONES`, `ALTER TABLE` or `DROP TABLE`. |
| `INVALID_ARGUMENT reason=entry_too_large` | Not applied. The commit exceeds 20 MiB. |
| `INVALID_ARGUMENT reason=replication_fenced` | Not applied. The statement has no replicated form, as every rename, swap, index, slot, user and grant statement, or this member failed and needs a restart. |
| `INVALID_ARGUMENT reason=table_grants` | Not applied. A user has a grant on the table of `DROP TABLE`, and the group cannot take it away. |
| `OUTCOME_UNKNOWN stage=replication_quorum reason=quorum_timeout` | The wait limit passed. The entry keeps its chunks and is committed or replaced later. |
| `OUTCOME_UNKNOWN stage=replication_quorum reason=leader_changed` | The next leader decides. |
| `OUTCOME_UNKNOWN stage=replication_quorum reason=storage` | The local log failed after the entry was staged. This member stops. |

A write with an [ID](request-ids.md) can be repeated on the serving leader after any of these. The leader answers the retained result, or performs the write if its entry was replaced. A repeat on the same leader waits for the pending entry.

## Peer sessions

After authenticating over TLS with SCRAM channel binding, a peer opens a control session with the statement below. All four arguments are quoted CQL text literals.

```sql
REPLICATION HELLO 'group-id' 'sending-member-id' 'genesis-sha256' 'roster-sha256'
```

Connect to the receiving member's roster endpoint, validate its TLS certificate, and verify the SCRAM server signature. Send the group ID, your own member ID, the common genesis digest and the roster digest. The receiving server verifies the login user against the named bootstrap identity, checks group and both digests, and excludes its own member ID. On success the reply includes `state` set to `bootstrapped`, both fence booleans and the four identity fields. It adds the boolean `log_fetch` with value true when the receiver can serve committed log entries. Verify the group, digests and receiving member ID against the intended destination before treating the connection as a peer.

An identity or digest mismatch or an unbound login receives `AUTH_FAILED reason=peer_mismatch`. A repeated admission on the same connection receives `INVALID_ARGUMENT reason=duplicate_peer`. A receiver without election service also refuses a second live session for the same member. With election service, a member can reconnect while its earlier session is still open. A successful admission reserves that connection for replication control until it closes. `PING` is available. Ordinary CQL receives `INVALID_ARGUMENT reason=peer_connection`. A standalone server or a managed server awaiting bootstrap returns `INVALID_ARGUMENT reason=replication_fenced` for peer admission.

An accepted cancellation or timeout with `applied=false` leaves the member unreserved by that statement. Once admission enters its decision, cancellation cannot replace the admission reply.

Election peers verify the same immutable identities in both directions. Their peer HELLO includes the group election fields, a random per-process `instance_id` of 32 lowercase hexadecimal digits and `catalog_cut`. The latter is the lowercase hex SHA-256 of the concatenated binary SHA-256 digests of the settled users and catalog revision files. Verify that it matches the local cut between two voters. The cuts may differ when either end has no vote, because the leader can replace the directory of such a member. An inbound RPC must carry the instance ID observed on the live outbound connection to that sender's registered TLS endpoint. Closing that connection invalidates the binding. Only the authenticated destination's reply can count for that member.

## Votes and appends

```sql
REPLICATION VOTE 'instance' <term> <last-term> <last-index> 'prefix'
REPLICATION APPEND 'instance' <term> <previous-term> <previous-index> 'prefix' <commit-index> [ENTRY <entry-term> 'payload' | ENTRIES $1 | SNAPSHOT 'preceding-prefix' 'payload']
```

Send these statements only on admitted election connections. The numbers are unsigned decimal integers. The prefix is the 64-digit lowercase hex digest through the named position, all zeros at genesis. A heartbeat omits ENTRY and SNAPSHOT. The payload is one [election catalog record](../storage-format/replication-membership.md#election-catalog-records) in lowercase hex. With ENTRY it is at the next index. The sender's current term can exceed the entry term during reconciliation.

A leader sends SNAPSHOT after a refusal shows that the peer ends below the leader's compacted base or conflicts there. The payload is then the record at the named position itself, and the preceding prefix is the digest just before it. A receiver that already holds the position treats the statement as a heartbeat. Otherwise it checks the record against the prefix, its applied catalog and its committed configuration, makes the base durable and reports a match. It refuses a base at or below its committed index, above the advertised commit index, or without a voter or retirement that it has committed. A catalog or table entry is never sent this way. If one lies at the base or above it, the leader names its last committed election record instead.

A leader with synchronous writes sends SNAPSHOT to a peer in the same mode that misses entries below its base. The record then states only the voter configuration at that position, since the entry there can be a write, and the preceding prefix repeats the prefix. The receiver never installs it from this statement.

A receiver in that mode, or one whose applied catalog differs from the record, refuses the statement and needs the leader's directory. It opens another peer session to the leader and [fetches a snapshot](#fetch-a-snapshot) at the named position or above.

A member with synchronous writes sends ENTRIES instead of ENTRY. The parameter is one checked [batch](../storage-format/replication-log.md#segments) that follows the named position, with up to 1 MiB of entries or a single larger one. The receiver syncs what it takes before it reports a match. When its tables are far behind, it takes only the first entries of a batch, or none, and the match names the last one that it holds. Send the rest at the next heartbeat. It refuses a [write or maintenance entry](../storage-format/replication-log.md) unless it has the same mode, which the peer HELLO reports as boolean `sync_writes`. A leader can send heartbeats on a second connection while a large append is on its way. They name a position that the peer already confirmed.

Both replies are maps with unsigned `term` and `index`, a 32-byte binary bulk `prefix`, and a boolean `granted` for votes or `matched` for appends. A grant echoes the candidate's position proof. A match confirms the exact durable prefix through the supplied entry or heartbeat position. A refusal reports the receiver's last index as a probe hint and a zero digest. If the named position lies below the receiver's own compacted base, the refusal reports its committed index with the prefix digest there. A member with synchronous writes does so for every position that it does not hold. The leader can continue from that index if its log has the same digest. Step down on a higher term. Never count a refusal, duplicate, outdated term or mismatched proof. A connection without peer admission receives `AUTH_FAILED reason=peer_required`.

## Fetch committed log entries

```sql
REPLICATION FETCH <preceding-term> <preceding-index> [OFFSET <bytes>]
```

Send fetch only when the `REPLICATION HELLO` reply has `log_fetch` set to true. Election members and members whose roster has two names for one endpoint omit the field. Without it, use another source.

Request the entry immediately after a checked preceding position. Use term and index zero for genesis. All arguments are unsigned decimal 64-bit integers. The offset defaults to zero and addresses bytes within the next entry's payload. A connection without an admitted peer receives `AUTH_FAILED reason=peer_required`. A member that omits `log_fetch` answers `INVALID_ARGUMENT reason=replication_fenced`.

Every successful log fetch reply is a map with bulk-string `state` and unsigned `base_term`, `base_index`, `commit_term` and `commit_index`. The base is the local snapshot position, or term and index zero for an uncompacted log. The commit position is the last committed entry, including a compacted base with no committed suffix. Its term and index are both zero at genesis. Each reply reflects a complete applied cut, which can advance between requests.

| State | Condition |
|---|---|
| `entry` | The preceding term and index match a retained committed position and a committed entry follows. |
| `caught_up` | The preceding position matches the source's committed end. |
| `snapshot_required` | The preceding index is below the source's compacted base. |
| `no_match` | The preceding index is above the source's commit index, or its retained term differs. |

`entry` and `caught_up` include `preceding_prefix`, the 32-byte binary bulk string with the [applied-prefix digest](../storage-format/replication-membership.md#managed-catalog-replay) through the requested preceding position. At genesis all 32 bytes are zero.

Only `entry` adds the unsigned fields `entry_term`, `entry_index`, `entry_size` and `offset`, plus the binary bulk string `data`. The data starts at the requested offset and contains the remaining payload bytes up to 32,768 bytes. An offset at or above `entry_size` returns `INVALID_ARGUMENT reason=replication_offset` for an entry reply. Other states are determined by the preceding position alone. Request the next fragment with the same preceding position and the offset advanced by the data length. After the complete entry has been checked, use its term and index as the preceding position for the next entry. When opening a new peer session, begin again at offset zero for any incomplete entry. Each request returns at most one fragment and uses the normal server reply admission budget. `commit_index` may be ahead of the returned fragment or entry.

The receiver selects an explicitly configured roster member and committed-end term. It authenticates with TLS certificate verification and channel-bound SCRAM, including verification of the server signature, then checks the source's peer admission fields. Every reply must report the pinned term and a nondecreasing committed end. A round targets the first advertised commit index. A matching `caught_up` or `entry` reply must prove the prefix through that index before publication. A later round can fetch new commits. A reply is limited to 64 KiB and a batch is subject to the local directory log bounds.

Pinned catch-up is refused before connecting after election admission, with a stored vote, or when the stored term exceeds the last durable log term. Participating members use authenticated appends and omit `log_fetch`. They refuse log fetches with `INVALID_ARGUMENT reason=replication_fenced`. Only the serving leader answers a snapshot fetch during elections.

On `RATE_LIMITED reason=statements_per_sec`, the receiver resends the same peer statement after the advertised `retry_after_ms` if the wait fits its overall transfer deadline.

## Fetch a snapshot

After `snapshot_required`, discard the incomplete batch and request a snapshot on the admitted connection. Pass the pinned term and last observed commit index.

```sql
REPLICATION FETCH SNAPSHOT <term> <index> [OFFSET <bytes>]
```

A snapshot holds the metadata of the source's complete applied cut and the digest of its table tree. Offset zero pins those bytes for this transfer. Each reply has bulk-string `state` equal to `snapshot`, unsigned `commit_term`, `commit_index`, `snapshot_term`, `snapshot_index`, `snapshot_size` and `offset`, and binary bulk strings `sha256` and `data`. The digest is the 32-byte SHA-256 of the entire snapshot. Request consecutive fragments of up to 32,768 bytes on the same connection. The source releases the pinned bytes after the final fragment. A new connection must start at offset zero. An offset outside the pinned snapshot, or a nonzero offset without one, returns `INVALID_ARGUMENT reason=replication_offset`. A source without a snapshot, or with another committed term or a lower commit index, returns `INVALID_ARGUMENT reason=replication_fenced`.

The receiver checks the common digest, lengths, offsets, group, genesis, roster and snapshot position. After staging, it requests a log fetch at the snapshot position to recheck the term and applied-prefix proof before publishing the guard. A missing proof, unsupported snapshot request or changed term aborts installation. `commit_term` identifies a committed log entry. A pinned transfer cannot carry election records.

During elections, send the leader's current term. The snapshot then ends at the leader's last committed election record and carries the users and catalog that the record names. The receiver installs it only while it still follows that leader in that term and its own committed index is lower. No further exchange with the leader is needed. [Managed directory log durability](../durability/replication-group.md)

A leader with synchronous writes serves a private copy of its directory at one applied index. While it makes that copy, the reply has only `state` equal to `preparing`, `commit_term` and `commit_index`. Repeat the request at offset zero after a second, also on another connection. In a `snapshot` reply `commit_index` is then the index of the copy. One copy serves every peer until ten minutes pass without a request or the term ends.

## Fetch a table tree

A table entry and a snapshot name their tables by a [tree digest](../storage-format/replication-membership.md#guarded-directory-installation). Request the tree in pieces on an admitted connection.

```sql
REPLICATION FETCH TREE 'tree-sha256' [FILE <record-offset>] [OFFSET <bytes>] [LIMIT <bytes>]
```

The digest is 64 lowercase hexadecimal digits. Without `FILE` the piece comes from the encoded records of the tree. With `FILE` it comes from the file whose record starts at that offset among the records, and it continues through the files that follow. `OFFSET` counts bytes in the records or in the first file and defaults to zero. The server returns at most 1 MiB and at most `LIMIT` bytes.

Every reply is a map with bulk-string `state` and unsigned `commit_term` and `commit_index`. State `tree` adds the unsigned `offset` and the binary bulk strings `sha256` and `data`. The digest covers this piece alone. State `no_tree` means that the source holds other tables now. Read its log or snapshot again to learn the new tree. A position outside the tree receives `INVALID_ARGUMENT`.

Pieces depend only on the digest and the position. After a lost connection, open another peer session and continue with the first missing byte. A source without election service refuses that session with `duplicate_peer` until it has closed the lost one, so repeat the HELLO within the deadline. Check every piece against `sha256`, every complete file against its record, and the records against the tree digest. A receiver can skip a file that it already holds with the same length and digest. The serving member reads each piece from its live files and keeps no copy for the receiver. A leader with synchronous writes serves the tree of its latest directory copy instead.

A source serves only the tree of its current applied cut. When a received log suffix has several table entries, only the tree of the last one is needed. The earlier digests link the history.
