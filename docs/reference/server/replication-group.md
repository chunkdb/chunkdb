# Replication group membership

Managed members serve reads from a durable directory cut. They can fetch committed catalog and table changes at startup and continue catching up while running. Group client writes and elections stay fenced. For standalone replication, see [Operate a follower table](../../REPLICATION.md).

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

The bootstrap file accepts 1 to 64 voters. Member IDs use the [table-name syntax](../../storage-format/directory-layout.md#directory-layout). Use a different ID, endpoint and SCRAM user for each voter. Endpoints are `chunks://` server URIs up to 255 bytes with the root path and no credentials. An IPv4 address and its IPv4-mapped IPv6 form count as the same host. Blank lines and `#` comments are allowed. Start an inline comment after whitespace. Voter lines can appear in any order. Each server stores them in member-ID order.

After membership is published, restart with the data directory, SCRAM authentication, and a `chunks://` listener with a valid certificate and key. If you repeat the bootstrap flags, the group ID, local ID, genesis and roster must match the stored values. A crash that leaves an activation bit alone can be resumed with the bootstrap flags. A surviving bootstrap decision resumes without those flags. A managed member always holds the exclusive writer lock and serving lease. An independent read-only server on the same live directory blocks bootstrap, so stop it before starting the managed member. [Replication group bootstrap durability](../../durability/replication-group.md)

Keep `chunkdb.replication.log` and `chunkdb.replication.inventory` with the member's data directory. Routine startup checks the sealed file names, lengths and metadata. Reads check the image and WAL contents as they load chunks. A missing or invalid required file prevents startup. Check the directory with `chunkdb_verify` if startup or a read reports damage. An upgraded roster can retain a legacy endpoint alias. Log append stays fenced for such a roster. [Managed directory log durability](../../durability/replication-group.md)

Startup completes any checked catalog replay before serving. A surviving `chunkdb.replication.apply` file binds that recovery to the committed entry. Keep it with the directory if startup is interrupted. Preserve `chunkdb.replication.applied` with the log once the member has applied entries. The member can compact the applied prefix into the local log at startup. Use a binary that supports the compacted log format when reopening that directory. [Managed catalog replay and compaction](../../storage-format/replication-membership.md#compacted-catalog-snapshot-base)

## Catch up before serving reads

For manual recovery, choose a trusted source from the persisted roster. On that server, use `SHOW REPLICATION GROUP` to get the term of its committed end. Use that positive term and the source's member ID when starting the receiver. Supply the password for the receiving member's roster user in the first line of a file readable only by its owner on POSIX. The receiver uses the source's roster endpoint and validates its TLS certificate against the given CA file or the system trust store.

At genesis the source reports term and index zero. Start without catch-up flags until the source has a committed entry.

```sh
chunkdb_server --data-dir /srv/chunkdb/member-b \
  --listen-uri chunks://b.example:4242/ --tls-cert ./b.pem --tls-key ./b.key \
  --replication-catch-up-from a --replication-catch-up-term 7 \
  --replication-peer-password-file ./b-password --replication-peer-ca-file ./group-ca.pem
```

The receiver finishes local recovery first. It fetches a committed suffix when the source retains the receiver's position. If the source has compacted past it, the receiver requests a snapshot on the same authenticated connection. Use a source that supports snapshot transfer. The receiver checks the group, roster, genesis, term, checksums, catalog epoch and table identities before replacing data. It keeps its own member ID and opens reads only after the resulting cut and user registry are durable.

Allow space for a second copy of the tables, inventory, log and metadata on the same filesystem. The encoded table tree is limited to 64 MiB. A table entry, including its complete table tree and catalog records, must also fit the 64 MiB directory log. This mode requires the same table names and epochs on both members.

Each transfer has a 30-second deadline. Use `--replication-catch-up-timeout-ms` to allow more time for DNS, TCP, TLS, SCRAM, rate limits and all fragments. Snapshot staging must leave time for the final peer check before the install decision.

## Keep a running member caught up

Add `--replication-catch-up-interval-ms 1000` to the command above to start another fetch one second after each completed round. Without this flag the server catches up only at startup. Each round follows a finite committed cut so the source can keep advancing. Reads continue at the old cut during transfer and staging and wait during publication. Compare `commit_index` in `SHOW REPLICATION GROUP` on both members to monitor lag. The term pin and source selection apply to this process only.

If the source is unavailable, reports another term, conflicts with the local prefix or sends invalid data, the member logs the error, keeps serving its current cut and tries again. The pause doubles after each failed round, up to one minute or the configured interval if that is longer. Check the source's identity and `commit_term`, certificate, credentials and available space. Restart the member to change the source or term, and never lower a term pin to bypass a refusal. A failure after publication has begun fences statements and stops the server with exit status 1. Restart it to finish recovery.

## Recover an interrupted transfer

Keep the data directory intact, including `chunkdb.replication.install` and `.chunkdb.lock/replication.stage`. Restart the same member with its usual TLS and SCRAM settings. Omit the catch-up flags to recover the last local decision without contacting a peer. Startup discards uncommitted staging, finishes any guarded installation and replays committed entries before serving. Use `chunkdb_verify --data-dir /srv/chunkdb/member-b` on a stopped member to check the evidence. If it reports `replication_install_invalid`, preserve the files and investigate the damage. Removing the guard or copying another member's log can destroy the information needed to recover. [Managed directory log durability](../../durability/replication-group.md)

## Inspect membership

Run `SHOW REPLICATION GROUP` with MONITOR or ADMIN on `*`. The statement reports whether the local server is standalone, requires bootstrap input, or has persisted membership. It also reports the active write and election fences and the voter roster. Members that can serve peer fetches report `commit_term` and `commit_index` for the cut they serve. [Replication group protocol](../../protocol/replication-group.md)
