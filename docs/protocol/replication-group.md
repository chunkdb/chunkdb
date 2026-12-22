# Replication group protocol

`SHOW REPLICATION GROUP` requires MONITOR or ADMIN on `*`. Its reply is a map. These are all the fields for each state.

| State | Fields |
|---|---|
| `standalone` | `state` only |
| `bootstrap_required` | `state`, `writes_fenced` and `elections_fenced` both true, and an empty `voters` array |
| `bootstrapped` | `state`, both fence booleans true, `group_id`, `member_id`, `genesis`, `roster_digest`, `voters`, and when fetch is available, unsigned `commit_term` and `commit_index` |

`state` and the identity fields are bulk strings. `group_id` is 32 lowercase hexadecimal digits. `genesis` and `roster_digest` are 64 lowercase hexadecimal digits. Each entry in `voters` is a map with bulk strings `member_id`, `endpoint` and `peer_user`, in ascending member-ID order. The roster digest is SHA-256 over the encoded voter count and entries from the [membership record](../storage-format/replication-membership.md).

A managed server appends `quorum_failover` to its final HELLO `features` array and adds `replication.group` with the state, fences and available identity fields from SHOW. Its `replication.role` is `unknown` and `replication.read_only` is true. The feature announces membership and peer admission with writes and elections fenced. Disallowed statements receive `INVALID_ARGUMENT reason=replication_fenced`.

After authenticating over TLS with SCRAM channel binding, a peer opens a control session with the statement below. All four arguments are quoted CQL text literals.

```sql
REPLICATION HELLO 'group-id' 'sending-member-id' 'genesis-sha256' 'roster-sha256'
```

Connect to the receiving member's roster endpoint, validate its TLS certificate, and verify the SCRAM server signature. Send the group ID, your own member ID, the common genesis digest and the roster digest. The receiving server verifies the login user against the named voter, checks group and both digests, and excludes its own member ID. On success the reply includes `state` set to `bootstrapped`, both fence booleans and the four identity fields. It adds the boolean `log_fetch` with value true when the receiver can serve committed log entries. Verify the group, digests and receiving member ID against the intended destination before treating the connection as a peer.

An identity or digest mismatch or an unbound login receives `AUTH_FAILED reason=peer_mismatch`. A second live session for the same authenticated member on the same receiving server, or a repeated admission on the same connection, receives `INVALID_ARGUMENT reason=duplicate_peer`. A successful admission reserves that connection for replication control until it closes. `PING` is available. Ordinary CQL receives `INVALID_ARGUMENT reason=peer_connection`. A standalone server or a managed server awaiting bootstrap returns `INVALID_ARGUMENT reason=replication_fenced` for peer admission.

An accepted cancellation or timeout with `applied=false` leaves the member unreserved by that statement. Once admission enters its decision, cancellation cannot replace the admission reply.

Duplicate-session rejection is local to each receiving server. Copies using the same credentials can authenticate to different receivers. Voting stays fenced until group-wide instance fencing is available.

## Fetch committed log entries

```sql
REPLICATION FETCH <preceding-term> <preceding-index> [OFFSET <bytes>]
```

Send fetch only when the `REPLICATION HELLO` reply advertises `log_fetch` as true. Earlier members and members with legacy endpoint aliases omit the field. When the field is absent, keep the session for supported control operations or choose another source that advertises fetch.

Request the entry immediately after a checked preceding position. Use term and index zero for genesis. All arguments are unsigned decimal 64-bit integers. The offset defaults to zero and addresses bytes within the next entry's payload. A connection without an admitted peer receives `AUTH_FAILED reason=peer_required`. A server that recognizes fetch and has a legacy roster with endpoint aliases refuses it with `INVALID_ARGUMENT reason=replication_fenced`.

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

On `RATE_LIMITED reason=statements_per_sec`, the receiver resends the same peer statement after the advertised `retry_after_ms` if the wait fits its overall transfer deadline.

## Fetch a snapshot

After `snapshot_required`, discard the incomplete batch and request a snapshot on the admitted connection. Pass the pinned term and last observed commit index.

```sql
REPLICATION FETCH SNAPSHOT <term> <index> [OFFSET <bytes>]
```

Offset zero pins the source's complete applied cut for this transfer. Each reply has bulk-string `state` equal to `snapshot`, unsigned `commit_term`, `commit_index`, `snapshot_term`, `snapshot_index`, `snapshot_size` and `offset`, and binary bulk strings `sha256` and `data`. The digest is the 32-byte SHA-256 of the entire snapshot. Request consecutive fragments of up to 32,768 bytes on the same connection. The source releases the pinned bytes after the final fragment. A new connection must start at offset zero.

The receiver checks the common digest, lengths, offsets, group, genesis, roster and snapshot position. After staging, it requests a log fetch at the snapshot position to recheck the term and applied-prefix proof before publishing the guard. A missing proof, unsupported snapshot request or changed term aborts installation. `commit_term` identifies a committed log entry. Voting and election authority remain fenced. [Managed directory log durability](../durability/replication-group.md)
