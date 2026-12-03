# Replication group protocol

`SHOW REPLICATION GROUP` requires MONITOR or ADMIN on `*`. Its reply is a map. These are all the fields for each state.

| State | Fields |
|---|---|
| `standalone` | `state` only |
| `bootstrap_required` | `state`, `writes_fenced` and `elections_fenced` both true, and an empty `voters` array |
| `bootstrapped` | `state`, both fence booleans true, `group_id`, `member_id`, `genesis`, `roster_digest`, and `voters` |

`state` and the identity fields are bulk strings. `group_id` is 32 lowercase hexadecimal digits. `genesis` and `roster_digest` are 64 lowercase hexadecimal digits. Each entry in `voters` is a map with bulk strings `member_id`, `endpoint` and `peer_user`, in ascending member-ID order. The roster digest is SHA-256 over the encoded voter count and entries from the [membership record](../storage-format/replication-membership.md).

A managed server appends `quorum_failover` to its final HELLO `features` array and adds `replication.group` with the same map as SHOW without `voters`. Its `replication.role` is `unknown` and `replication.read_only` is true. The feature announces membership and peer admission with writes and elections fenced. Disallowed statements receive `INVALID_ARGUMENT reason=replication_fenced`.

After authenticating over TLS with SCRAM channel binding, a peer opens a control session with the statement below. All four arguments are quoted CQL text literals.

```sql
REPLICATION HELLO 'group-id' 'sending-member-id' 'genesis-sha256' 'roster-sha256'
```

Connect to the receiving member's roster endpoint, validate its TLS certificate, and verify the SCRAM server signature. Send the group ID, your own member ID, the common genesis digest and the roster digest. The receiving server verifies the login user against the named voter, checks group and both digests, and excludes its own member ID. On success the reply is the bootstrapped map without `voters`. Verify its group, digests and receiving member ID against the intended destination before treating the connection as a peer.

An identity or digest mismatch or an unbound login receives `AUTH_FAILED reason=peer_mismatch`. A second live session for the same authenticated member on the same receiving server, or a repeated admission on the same connection, receives `INVALID_ARGUMENT reason=duplicate_peer`. A successful admission reserves that connection for replication control until it closes. `PING` is available and ordinary CQL receives `INVALID_ARGUMENT reason=peer_connection`. A standalone server or a managed server awaiting bootstrap returns `INVALID_ARGUMENT reason=replication_fenced` for peer admission.

An accepted cancellation or timeout with `applied=false` leaves the member unreserved by that statement. Once admission enters its decision, cancellation cannot replace the admission reply.

Duplicate-session rejection is local to each receiving server. Copies using the same credentials can authenticate to different receivers. Voting stays fenced until group-wide instance fencing is available.

The managed directory log and genesis inventory are checked locally at startup. Committed catalog metadata is replayed before connections are admitted. A member can compact its applied catalog prefix into a local snapshot base. Bootstrap and managed startup require exclusive serving access to the live directory. The authenticated control session supports peer admission and PING. Log and snapshot transfer are pending. [Managed directory log durability](../durability/replication-group.md)
