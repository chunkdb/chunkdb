# Replication group membership

Managed directories serve reads and can elect a leader to change voting membership. Application writes remain fenced on every member. Standalone servers and asynchronous table followers keep their existing behavior. [Operate a follower table](../../REPLICATION.md)

## Bootstrap a group

1. Start a standalone directory and create a dedicated SCRAM user for each voter. Use a different credential for each member. Peer users need no CQL grants. Enable `feature_activation` if the directory lacks it. If the directory contains tables, run `ENABLE FEATURE 'commit_groups'` to establish checked catalog ownership. Enable `catalog_revision` if the directory lacks it. Finish any pending recovery, run `FLUSH WAL`, and stop the writer and all independent read-only servers on the seed. Managed replication requires native WAL tables. Use `--no-shared-durability-log` when creating new `fsync-wal` tables for a seed, or convert existing shared-log tables on the stopped seed with `chunkdb_server --data-dir ./seed --print-replication-genesis --convert-shared-durability-log`. The conversion checkpoints the tables and preserves their durability modes and retained feed history. Rerun the same command if it is interrupted.
2. Use the genesis digest printed by the conversion, or compute it on the stopped directory with the following command. Genesis printing creates a settled `chunkdb.catalog` baseline if the record is absent, interrupted or out of revisions. Copy the seed after the command succeeds.

   ```sh
   chunkdb_server --data-dir ./seed --print-replication-genesis
   ```

3. Copy the stopped seed to a new empty destination for each member. Exclude `.chunkdb.lock` directories, which contain local writer metadata. A copied `writer.meta` from another host causes startup to refuse the destination. Leave the source lock metadata in place.

   ```sh
   rsync -a --exclude='.chunkdb.lock/' ./seed/ a.example:/srv/chunkdb/member-a/
   ```

   Choose a nonzero group ID made of 32 lowercase hexadecimal digits. Create the same bootstrap file for every member using the printed digest in place of `<genesis-sha256>`.

   ```text
   group 3a78d434c7124ad8a8baa1b094e8b041
   genesis <genesis-sha256>
   voter a chunks://a.example:4242/ peer_a
   voter b chunks://b.example:4242/ peer_b
   voter c chunks://c.example:4242/ peer_c
   ```

4. Start each copy with its own member ID, TLS certificate and private key. Keep the bootstrap file, TLS files, and logs outside the data directories.

   ```sh
   chunkdb_server --data-dir /srv/chunkdb/member-a --replication-bootstrap ./voters.txt --replication-member a \
     --listen-uri chunks://a.example:4242/ --tls-cert ./a.pem --tls-key ./a.key
   ```

The bootstrap file accepts 1 to 64 identities with at least one voter. To reserve a nonvoting member, provision its SCRAM user on the seed and include a line such as `learner d chunks://d.example:4242/ peer_d` on every member before bootstrap. Member IDs use the [table-name syntax](../../storage-format/directory-layout.md#directory-layout). Use a different ID, endpoint and SCRAM user for each member. Endpoints are `chunks://` server URIs up to 255 bytes with the root path and no credentials. An IPv4 address and its IPv4-mapped IPv6 form count as the same host. Blank lines and `#` comments are allowed. Start an inline comment after whitespace. Member lines can appear in any order. Each server stores them in member-ID order.

After membership is published, restart with the data directory, SCRAM authentication, and a `chunks://` listener with a valid certificate and key. If you repeat the bootstrap flags, the group ID, local ID, genesis and roster must match the stored values. A crash that leaves an activation bit alone can be resumed with the bootstrap flags. A surviving bootstrap decision resumes without those flags. A managed member always holds the exclusive writer lock and serving lease. An independent read-only server on the same live directory blocks bootstrap, so stop it before starting the managed member. [Replication group bootstrap durability](../../durability/replication-group.md)

Before the first upgrade attempt, back up the stopped member's entire data directory for rollback. Startup can durably write membership version 3 before opening the listener, even if the server later exits with an error. Once version 3 is published, use a binary that supports it or use the pre-upgrade copy for rollback. If the new record cannot fit, the server continues with version 2 and logs that the upgrade was deferred. [Local term and vote](../../storage-format/replication-membership.md#local-term-and-vote)

Keep `chunkdb.replication.log` and `chunkdb.replication.inventory` with the member's data directory. Routine startup checks the sealed file names, lengths and metadata. Reads check the image and WAL contents as they load chunks. A missing or invalid required file prevents startup. Check the directory with `chunkdb_verify` if startup or a read reports damage. An upgraded roster can retain a legacy endpoint alias. Log append stays fenced for such a roster. [Managed directory log durability](../../durability/replication-group.md)

Startup completes any checked catalog replay before serving. A surviving `chunkdb.replication.apply` file binds that recovery to the committed entry. Keep it with the directory if startup is interrupted. Preserve `chunkdb.replication.applied` with the log once the member has applied entries. The member can compact the applied prefix into the local log at startup. Use a binary that supports the compacted log format when reopening that directory. [Managed catalog replay and compaction](../../storage-format/replication-membership.md#compacted-catalog-snapshot-base)

## Catch up before serving reads

Choose a trusted source from the persisted roster. On that server, use `SHOW REPLICATION GROUP` to get the term of its committed end. Use that positive term and the source's member ID when starting the receiver. Supply the password for the receiving member's roster user in the first line of a file readable only by its owner on POSIX. The receiver uses the source's roster endpoint and validates its TLS certificate against the given CA file or the system trust store.

Pinned catch-up is available before election participation. A recorded vote or a local term ahead of the last durable log term causes startup with pinned catch-up flags to fail. Those members require catch-up from an authenticated current leader.

At genesis the source reports term and index zero. Start without catch-up flags until the source has a committed entry.

```sh
chunkdb_server --data-dir /srv/chunkdb/member-b \
  --listen-uri chunks://b.example:4242/ --tls-cert ./b.pem --tls-key ./b.key \
  --replication-catch-up-from a --replication-catch-up-term 7 \
  --replication-peer-password-file ./b-password --replication-peer-ca-file ./group-ca.pem
```

Catch-up holds startup admission until the receiver has fetched and durably applied the source's retained committed suffix. Reads begin at that cut and use the resulting local user registry. The source must be able to match the receiver's current applied position. An unavailable source, a mismatched term or prefix, or a compacted base ahead of the receiver prevents startup with these flags. These flags authorize a source for this startup only. Catch-up runs again on a subsequent start when the flags are supplied. [Managed directory log durability](../../durability/replication-group.md)

The peer transfer has a single 30-second deadline. Use `--replication-catch-up-timeout-ms` to set a different budget. It includes DNS, TCP, TLS and SCRAM setup, all fragments and any waiting for the source's statement rate limit. Local validation and durable replay have their own storage work after transfer.

## Elect a leader and change voters

Start every voter and learner at its registered endpoint. Use the same settled catalog cut on each member. Complete any pinned catch-up first. Supply each member's own peer password and the CA that verifies the roster endpoints.

```sh
chunkdb_server --data-dir /srv/chunkdb/member-a \
  --listen-uri chunks://a.example:4242/ --tls-cert ./a.pem --tls-key ./a.key \
  --replication-elections on --replication-peer-password-file ./a-password \
  --replication-peer-ca-file ./group-ca.pem
```

Election admission persists membership version 4 and disables pinned catch-up permanently for that directory. Keep the election flags on restart. Omitting them opens a fenced reader. Never restore an older copy of a voting directory or start two processes with the same identity. Keep each endpoint routed to one member. Members need bidirectional peer connectivity. A member behind a compacted base cannot catch up by append alone.

Use `SHOW REPLICATION GROUP` to locate the leader, then open a fresh session there. Wait for `role=leader` and `writes_fenced=false`. With ADMIN on `*`, add a caught-up bootstrap learner or remove a voter. For example, with learner `d` provisioned and running, issue each change separately and wait for `OK` before the next.

```sql
ALTER REPLICATION GROUP ADD MEMBER 'd'
ALTER REPLICATION GROUP REMOVE MEMBER 'c'
```

Keep majorities of both rosters reachable during the transition. Removing a leader causes it to step down and can leave the result unknown to that session. Check the committed roster on the new leader. Retire a removed identity permanently. Editing the bootstrap file cannot grant voting rights or introduce an unprovisioned identity.

## Inspect membership

Run `SHOW REPLICATION GROUP` with MONITOR or ADMIN on `*`. Check `role`, `leader_id`, `term` and `voted_for` for election progress. Compare `last_index`, `commit_index` and `applied_index` for lag. During a committed joint change, both `voters` and `incoming_voters` are populated. Use `commit_term` for pinned catch-up before election admission. [All fields and error reasons](../../protocol/replication-group.md)
