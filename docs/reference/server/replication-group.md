# Replication group membership

Managed members serve reads from a durable directory cut. Before election admission they can fetch committed catalog and table changes at startup and continue catching up while running. With elections they choose a leader and change voting membership. Application writes remain fenced on every member. Standalone servers and asynchronous table followers keep their existing behavior. [Operate a follower table](../../REPLICATION.md)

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

For manual recovery, choose a trusted source from the persisted roster. On that server, use `SHOW REPLICATION GROUP` to get the term of its committed end. Use that positive term and the source's member ID when starting the receiver. Supply the password for the receiving member's roster user in the first line of a file readable only by its owner on POSIX. The receiver uses the source's roster endpoint and validates its TLS certificate against the given CA file or the system trust store.

Pinned catch-up is available before election participation. A recorded vote or a local term ahead of the last durable log term causes startup with pinned catch-up flags to fail. Those members get their log from the elected leader. The server also rejects `--replication-elections on` together with any catch-up flag.

At genesis the source reports term and index zero. Start without catch-up flags until the source has a committed entry.

```sh
chunkdb_server --data-dir /srv/chunkdb/member-b \
  --listen-uri chunks://b.example:4242/ --tls-cert ./b.pem --tls-key ./b.key \
  --replication-catch-up-from a --replication-catch-up-term 7 \
  --replication-peer-password-file ./b-password --replication-peer-ca-file ./group-ca.pem
```

The receiver finishes local recovery first. It fetches a committed suffix when the source retains the receiver's position. If the source has compacted past it, the receiver requests a snapshot on the same authenticated connection. Use a source that supports snapshot transfer. The receiver checks the group, roster, genesis, term, checksums, catalog epoch and table identities before replacing data. It keeps its own member ID and opens reads only after the resulting cut and user registry are durable.

Allow space for a second copy of the tables, inventory, log and metadata on the same filesystem. The receiver refuses a transfer that does not fit in the free space. Table size has no other fixed limit. The members can have different tables. The receiver creates, drops, renames and replaces its tables to match the source.

The connection and the log have a 30-second deadline. Use `--replication-catch-up-timeout-ms` to allow more time for DNS, TCP, TLS, SCRAM and rate limits. Each piece of the tables, at most 1 MiB, gets this time anew. If a transfer is interrupted, start the receiver with the same flags. It keeps the pieces it has and fetches the rest.

## Keep a running member caught up

Add `--replication-catch-up-interval-ms 1000` to the command above to start another fetch one second after each completed round. Without this flag the server catches up only at startup. Each round follows a finite committed cut so the source can keep advancing. Reads continue at the old cut during transfer and staging and wait during publication. Compare `commit_index` in `SHOW REPLICATION GROUP` on both members to monitor lag. The term pin and source selection apply to this process only.

If the source changes its tables during a transfer, the round continues with the new tables and keeps matching files. If the source is unavailable, reports another term, conflicts with the local prefix or sends invalid data, the member logs the error, keeps serving its current cut and tries again. The pause doubles after each failed round, up to one minute or the configured interval if that is longer. Check the source's identity and `commit_term`, certificate, credentials and available space. Restart the member to change the source or term, and never lower a term pin to bypass a refusal. A failure after publication has begun fences statements and stops the server with exit status 1. Restart it to finish recovery.

## Recover an interrupted transfer

Keep the data directory intact, including `chunkdb.replication.install`, `.chunkdb.lock/replication.stage` and `.chunkdb.lock/replication.trees`. Restart the same member with its usual TLS and SCRAM settings. Omit the catch-up flags to recover the last local decision without contacting a peer. Startup discards uncommitted staging, finishes any guarded installation and replays committed entries before serving. Use `chunkdb_verify --data-dir /srv/chunkdb/member-b` on a stopped member to check the evidence. If it reports `replication_install_invalid`, preserve the files and investigate the damage. Removing the guard or copying another member's log can destroy the information needed to recover. [Managed directory log durability](../../durability/replication-group.md)

## Elect a leader and change voters

Start every voter and learner at its registered endpoint. Use the same settled catalog cut on each voter. Complete any pinned catch-up of the voters first. A learner can start from an older cut, down to the sealed genesis. Supply each member's own peer password and the CA that verifies the roster endpoints.

```sh
chunkdb_server --data-dir /srv/chunkdb/member-a \
  --listen-uri chunks://a.example:4242/ --tls-cert ./a.pem --tls-key ./a.key \
  --replication-elections on --replication-peer-password-file ./a-password \
  --replication-peer-ca-file ./group-ca.pem
```

Election admission persists membership version 4 and disables pinned catch-up permanently for that directory. Keep the election flags on restart. Omitting them opens a fenced reader. Never restore an older copy of a voting directory or start two processes with the same identity. Keep each endpoint routed to one member. Members need bidirectional peer connectivity. The leader restores a member that has fallen behind its compacted log without operator action. A voter whose catalog cut differs from the group cannot take part, and a participating source does not serve pinned catch-up. Bring every voter to the same cut before you turn elections on.

A learner with an older cut gets the leader's users, catalog and tables while elections run. It serves its old cut during the transfer. Allow space for a second copy of the tables. If the transfer fails, the server logs the error and tries again after a pause of one second, which doubles up to one minute. A failure after publication has begun fences statements and stops the server with exit status 1. Restart it to finish recovery.

To replace a voter whose disk is lost, keep its identity out of service. Provision spare learner identities at bootstrap, because the roster cannot grow later. Copy the saved genesis seed to a new directory, bootstrap it as an unused learner, and start it with elections on. After `applied_index` reaches the leader's `commit_index`, add the learner and then remove the lost voter.

Use `SHOW REPLICATION GROUP` to locate the leader, then open a fresh session there. Wait for `role=leader` and `writes_fenced=false`. With ADMIN on `*`, add a caught-up bootstrap learner or remove a voter. For example, with learner `d` provisioned and running, issue each change separately and wait for `OK` before the next.

```sql
ALTER REPLICATION GROUP ADD MEMBER 'd'
ALTER REPLICATION GROUP REMOVE MEMBER 'c'
```

Keep majorities of both rosters reachable during the transition. Removing a leader causes it to step down and can leave the result unknown to that session. Check the committed roster on the new leader. Retire a removed identity permanently. Editing the bootstrap file cannot grant voting rights or introduce an unprovisioned identity.

## Take writes with a quorum

Create the tables, indexes and users before bootstrapping the group, and drop feed slots. Later changes to them are refused: members keep the same content in different files, and the log has no entry yet that describes such a change without naming files. Bring every member to the same log end with elections on, then restart one member after another with synchronous writes:

```sh
chunkdb_server --data-dir ./member-a --listen-uri chunks://0.0.0.0:4242/ --tls-cert cert.pem --tls-key key.pem --replication-elections on --replication-peer-password-file ./peer-password --replication-sync-writes on
```

The first such start reads every byte of the tables against the genesis and changes the directory for good. Older servers cannot open it afterwards. The leader takes writes once a majority runs in this mode. `SHOW REPLICATION GROUP` then reports `mode` as `synchronous`.

Send writes, including area writes and `SET CHUNKS`, to the leader, and `COMPACT TOMBSTONES` too. Another member refuses them with the leader's ID and endpoint. Log in again after a leadership change. Use a write [ID](../../protocol/request-ids.md) where a repeat after an unknown outcome must not apply twice. [Errors](../../protocol/replication-group.md#synchronous-writes)

Reads on the leader see every write acknowledged before them. Reads and watches on other members see a committed prefix that can be older. Use an odd number of voters: a group of three keeps taking writes with one member away.

A member that missed more entries than [`--replication-log-retain-bytes`](../../SERVER_FLAGS.md) keeps shows `needs_snapshot` in the leader's `progress`. It then takes a copy of the leader's directory by itself. Leave space for a second copy of the tables on both servers. The member serves its old cut during the transfer, closes its tables to switch, and follows the log again. A retention bound above the volume of writes during one such transfer avoids a second round.

A member whose disk is slower than the writes holds up the group if the majority needs it. Watch `applied_index` and `applied_durable_index` against `commit_index`.

## Inspect membership

Run `SHOW REPLICATION GROUP` with MONITOR or ADMIN on `*`. Check `role`, `leader_id`, `term` and `voted_for` for election progress. Compare `last_index`, `commit_index` and `applied_index` for lag. During a committed joint change, both `voters` and `incoming_voters` are populated. Use `commit_term` for pinned catch-up before election admission. [All fields and error reasons](../../protocol/replication-group.md)
